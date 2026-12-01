// Command wings builds a self-contained coordinator with its worker embedded.
//
//	go run github.com/ligustah/wings/cmd/wings build -pkg ./job -o myapp
//
// You write a library package — work functions declared with flow.Define and a
// root marked with flow.Main — not a main. build generates two mains into a
// scratch directory under the module root and compiles them:
//
//	worker       imports your package for its Define calls and runs
//	             wings.WorkerMain; cross-compiled for each -worker platform.
//	coordinator  imports your package, embeds each worker with //go:embed, and
//	             runs wings.CoordinatorMain; built for -coordinator (default: this machine).
//
// Providers named by -providers are linked into the coordinator only, so a
// worker never carries a cloud SDK. A package that exports
// func Provisioner() wings.Provisioner overrides -provider. Split the work and
// coordinator packages with -coordinator-pkg to keep coordinator-only
// dependencies out of the worker.
package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
)

// blobName is the file the worker for p is embedded from.
func blobName(p platform) string { return "wings-worker-" + p.os + "-" + p.arch + ".bin.gz" }

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "build":
		if err := build(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "wings build: %v\n", err)
			os.Exit(1)
		}
	case "permissions":
		if err := permissions(os.Args[2:], os.Stdout); err != nil {
			fmt.Fprintf(os.Stderr, "wings permissions: %v\n", err)
			os.Exit(1)
		}
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "wings: unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `wings builds a self-contained coordinator with its worker embedded.

Usage:
  wings build -pkg <package> -o <output> [flags]
  wings permissions gcp|aws [flags]    set up credentials for a provider; see -h

Flags:
  -pkg              package holding your work functions; linked into BOTH halves (default ".")
  -coordinator-pkg  package holding the workflows; defaults to -pkg. Split it out to keep
                    anything only the coordinator needs out of the worker.
  -coordinator      os/arch to run the coordinator on (default: this machine)
  -worker           os/arch to run workers on, comma-separated to embed one for each;
                    each machine gets its own (default "linux/amd64,linux/arm64")
  -o                output path for the coordinator binary (required)
  -worker-out       also write the bare worker binary here (for inspection)
  -providers        clouds to link into the coordinator, comma-separated (default "gcp").
                    A bare name means github.com/ligustah/wings/<name>; empty links none.
  -tags             build tags, passed to go build
  -ldflags          extra linker flags, appended after -s -w
  -keep-debug       keep debug info; binaries are much larger
  -v                print the go build commands

Your package must declare, at package scope:
  var X = flow.Define(func(ctx flow.Context, in Input) (Out, error) { … })
  var _ = flow.Main(X)                    (at least one; with several, the binary takes -workflow;
                                          the input comes from -input as JSON, or is flow.None)
  func Provisioner() wings.Provisioner    (optional; overrides -provider)

Example:
  wings build -pkg ./job -coordinator windows/amd64 -o myapp.exe

`)
}

type platform struct{ os, arch string }

func (p platform) String() string { return p.os + "/" + p.arch }

func parsePlatform(s, what string) (platform, error) {
	os_, arch, ok := strings.Cut(s, "/")
	if !ok || os_ == "" || arch == "" {
		return platform{}, fmt.Errorf("%s platform %q must look like os/arch, e.g. linux/amd64", what, s)
	}
	return platform{os_, arch}, nil
}

// defaultWorkers are the platforms a coordinator carries a worker for unless
// -worker says otherwise.
const defaultWorkers = "linux/amd64,linux/arm64"

func parsePlatforms(s string) ([]platform, error) {
	var out []platform
	for f := range strings.SplitSeq(s, ",") {
		if f = strings.TrimSpace(f); f == "" {
			continue
		}
		p, err := parsePlatform(f, "worker")
		if err != nil {
			return nil, err
		}
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("-worker names no platform")
	}
	return out, nil
}

func joinPlatforms(ps []platform) string {
	s := make([]string, len(ps))
	for i, p := range ps {
		s[i] = p.String()
	}
	return strings.Join(s, ", ")
}

// buildWorkers compiles the worker in workerDir for every platform at once and
// gzips each into coordDir to be embedded.
func buildWorkers(workers []platform, scratch, workerDir, coordDir, workerOut string, opts buildOpts) error {
	lines := make([]string, len(workers))
	errs := make([]error, len(workers))
	var wg sync.WaitGroup
	for i, w := range workers {
		wg.Go(func() {
			bin := filepath.Join(scratch, "worker-"+w.os+"-"+w.arch+".bin")
			if errs[i] = goBuild(bin, workerDir, w, opts); errs[i] != nil {
				return
			}
			if workerOut != "" {
				out := workerOut
				if len(workers) > 1 {
					out += "-" + w.os + "-" + w.arch
				}
				if errs[i] = copyFile(bin, out); errs[i] != nil {
					return
				}
			}
			blob := filepath.Join(coordDir, blobName(w))
			if errs[i] = gzipTo(blob, bin); errs[i] != nil {
				return
			}
			lines[i] = fmt.Sprintf("worker       %-14s %s, embedded %s gzipped\n", w, sizeOf(bin), sizeOf(blob))
		})
	}
	wg.Wait()
	for _, l := range lines {
		fmt.Fprint(os.Stderr, l)
	}
	return errors.Join(errs...)
}

func build(args []string) error {
	fs := flag.NewFlagSet("build", flag.ExitOnError)
	pkg := fs.String("pkg", ".", "package holding your work functions")
	coordPkg := fs.String("coordinator-pkg", "", "package holding the workflows and Provisioner; defaults to -pkg")
	coordFlag := fs.String("coordinator", runtime.GOOS+"/"+runtime.GOARCH, "os/arch to run the coordinator on")
	workerFlag := fs.String("worker", defaultWorkers, "os/arch to run workers on, comma-separated to embed a worker for each")
	out := fs.String("o", "", "output path for the coordinator binary (required)")
	workerOut := fs.String("worker-out", "", "also write the bare worker binary here; with several, each gets -os-arch appended")
	providers := fs.String("providers", "gcp",
		"comma-separated cloud providers to link into the coordinator; a bare name means "+
			"github.com/ligustah/wings/<name>, a slash means an import path. Empty links none.")
	tags := fs.String("tags", "", "build tags")
	ldflags := fs.String("ldflags", "", "extra linker flags")
	keepDebug := fs.Bool("keep-debug", false, "keep debug info")
	verbose := fs.Bool("v", false, "print the go build commands")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *out == "" {
		return fmt.Errorf("-o is required")
	}
	if *coordPkg == "" {
		*coordPkg = *pkg
	}

	coord, err := parsePlatform(*coordFlag, "coordinator")
	if err != nil {
		return err
	}
	workers, err := parsePlatforms(*workerFlag)
	if err != nil {
		return err
	}

	work, err := describe(*pkg)
	if err != nil {
		return err
	}
	coordinate := work
	if *coordPkg != *pkg {
		if coordinate, err = describe(*coordPkg); err != nil {
			return err
		}
	}
	if work.Name == "main" {
		return fmt.Errorf("package %s is a main package; wings generates main for you, so -pkg must be a library package", *pkg)
	}

	api, err := inspectAPI(coordinate.Dir)
	if err != nil {
		return err
	}
	if coordinate.Dir != work.Dir {
		// Split build: the work package's Define calls and inferred names belong
		// in both mains too.
		workAPI, err := inspectAPI(work.Dir)
		if err != nil {
			return err
		}
		api.definesWorkflow = api.definesWorkflow || workAPI.definesWorkflow
		for site, name := range workAPI.names {
			if prev, dup := api.names[site]; dup && prev != name {
				return fmt.Errorf("two definitions share the call site %s (%s and %s); "+
					"add flow.WithName to one of them", site, prev, name)
			}
			api.names[site] = name
		}
	}
	if !api.definesWorkflow {
		return fmt.Errorf("package %s declares no root.\n"+
			"Add, at package scope:\n\n\tvar Main = flow.Define(func(ctx flow.Context, in Input) (Out, error) { … })\n\tvar _ = flow.Main(Main)\n",
			coordinate.ImportPath)
	}

	absOut, err := filepath.Abs(*out)
	if err != nil {
		return err
	}

	// Inside the module so the generated mains can import the user's package by
	// its normal path, with the module graph already correct.
	scratch, cleanup, err := scratchDir(work.Module.Dir)
	if err != nil {
		return err
	}
	defer cleanup()

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt)
	defer signal.Stop(sigs)
	go func() {
		if _, ok := <-sigs; ok {
			cleanup()
			os.Exit(130)
		}
	}()

	opts := buildOpts{tags: *tags, ldflags: *ldflags, keepDebug: *keepDebug, verbose: *verbose}

	// ---- worker ----
	workerDir := filepath.Join(scratch, "worker")
	if err := os.MkdirAll(workerDir, 0o755); err != nil {
		return err
	}
	workerSrc, err := workerMain(work.ImportPath, api.names)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(workerDir, "main.go"), workerSrc, 0o644); err != nil {
		return err
	}

	// ---- coordinator ----
	coordDir := filepath.Join(scratch, "coordinator")
	if err := os.MkdirAll(coordDir, 0o755); err != nil {
		return err
	}
	if err := buildWorkers(workers, scratch, workerDir, coordDir, *workerOut, opts); err != nil {
		return err
	}

	coordSrc, err := coordinatorMain(work.ImportPath, coordinate.ImportPath, workers,
		api.hasProvisioner, providerImports(*providers), api.names)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(coordDir, "main.go"), coordSrc, 0o644); err != nil {
		return err
	}

	fmt.Fprintf(os.Stderr, "coordinator  %-14s ", coord)
	if err := goBuild(absOut, coordDir, coord, opts); err != nil {
		fmt.Fprintln(os.Stderr)
		return err
	}
	fmt.Fprintln(os.Stderr, sizeOf(absOut))

	fmt.Fprintf(os.Stderr, "\n%s carries workers for %s.\n", absOut, joinPlatforms(workers))
	switch links := providerImports(*providers); {
	case api.hasProvisioner:
		fmt.Fprintf(os.Stderr, "-target remote uses the Provisioner your package exports.\n")
	case len(links) > 0:
		fmt.Fprintf(os.Stderr, "-target remote is available via -provider (%s).\n", *providers)
	default:
		fmt.Fprintf(os.Stderr, "No provider linked in and no Provisioner exported, so -target remote "+
			"is unavailable; inprocess and local work.\n")
	}
	return nil
}

// providerImports turns the -providers list into import paths. A bare name is a
// provider wings ships; anything with a slash is an import path.
func providerImports(list string) []string {
	var out []string
	for name := range strings.SplitSeq(list, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if !strings.Contains(name, "/") {
			name = wingsPkg + "/" + name
		}
		out = append(out, name)
	}
	return out
}

// pkgInfo is the part of `go list -json` we need.
type pkgInfo struct {
	Dir        string
	Name       string
	ImportPath string
	Module     struct{ Dir string }
}

func describe(pkg string) (pkgInfo, error) {
	var info pkgInfo
	cmd := exec.Command("go", "list", "-json", pkg)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return info, fmt.Errorf("go list %s: %w\n%s", pkg, err, strings.TrimSpace(stderr.String()))
	}
	if err := json.Unmarshal(out, &info); err != nil {
		return info, fmt.Errorf("parse go list output for %s: %w", pkg, err)
	}
	if info.Module.Dir == "" {
		return info, fmt.Errorf("package %s is not in a module; wings needs one to generate against", pkg)
	}
	return info, nil
}

type pkgAPI struct {
	definesWorkflow bool
	hasProvisioner  bool
	// names maps "<file>:<line>" of each nameless Define to the variable it is
	// assigned to, for flow.RegisterCallSiteNames.
	names map[string]string
}

// inspectAPI parses dir for an exported Provisioner, a flow.Main call, and the
// inferred names of nameless Define calls.
func inspectAPI(dir string) (pkgAPI, error) {
	api := pkgAPI{names: map[string]string{}}
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, dir, func(fi os.FileInfo) bool {
		return !strings.HasSuffix(fi.Name(), "_test.go")
	}, 0)
	if err != nil {
		return api, fmt.Errorf("parse %s: %w", dir, err)
	}
	for _, p := range pkgs {
		for _, f := range p.Files {
			for _, decl := range f.Decls {
				switch d := decl.(type) {
				case *ast.FuncDecl:
					if d.Recv == nil && d.Name.Name == "Provisioner" {
						api.hasProvisioner = true
					}
				case *ast.GenDecl:
					ast.Inspect(d, func(n ast.Node) bool {
						call, ok := n.(*ast.CallExpr)
						if !ok {
							return true
						}
						if callName(call) == "Main" {
							api.definesWorkflow = true
						}
						return true
					})
					if d.Tok == token.VAR {
						if err := collectNames(fset, d, api.names); err != nil {
							return api, err
						}
					}
				}
			}
		}
	}
	return api, nil
}

// callName is the selector name of a call, e.g. "Define" for flow.Define(…) or
// a dot-imported Define(…); "" for anything else.
func callName(call *ast.CallExpr) string {
	switch fn := call.Fun.(type) {
	case *ast.SelectorExpr:
		return fn.Sel.Name
	case *ast.Ident:
		return fn.Name
	}
	return ""
}

// collectNames records, for each `var X = flow.Define(…)` or
// flow.DefineBenchmark(…) with no WithName, the site "<base file>:<line>" → X.
// The base name matches what Define reads off the call stack under a -trimpath
// build.
func collectNames(fset *token.FileSet, d *ast.GenDecl, names map[string]string) error {
	for _, spec := range d.Specs {
		vs, ok := spec.(*ast.ValueSpec)
		if !ok {
			continue
		}
		for i, val := range vs.Values {
			call, ok := val.(*ast.CallExpr)
			if !ok || (callName(call) != "Define" && callName(call) != "DefineBenchmark") || i >= len(vs.Names) {
				continue
			}
			name := vs.Names[i].Name
			if name == "_" || hasWithName(call) {
				continue
			}
			pos := fset.Position(call.Pos())
			site := filepath.Base(pos.Filename) + ":" + fmt.Sprint(pos.Line)
			if prev, dup := names[site]; dup && prev != name {
				return fmt.Errorf("two definitions share the call site %s (%s and %s); "+
					"add flow.WithName to one of them", site, prev, name)
			}
			names[site] = name
		}
	}
	return nil
}

// hasWithName reports whether a Define call already carries a flow.WithName.
func hasWithName(call *ast.CallExpr) bool {
	for _, arg := range call.Args {
		if inner, ok := arg.(*ast.CallExpr); ok && callName(inner) == "WithName" {
			return true
		}
	}
	return false
}

func scratchDir(moduleDir string) (string, func(), error) {
	base := filepath.Join(moduleDir, ".wings-build")
	if err := os.MkdirAll(base, 0o755); err != nil {
		return "", nil, fmt.Errorf("create scratch dir: %w", err)
	}
	dir, err := os.MkdirTemp(base, "b-")
	if err != nil {
		return "", nil, fmt.Errorf("create scratch dir: %w", err)
	}
	return dir, func() {
		_ = os.RemoveAll(dir)
		_ = os.Remove(base) // parent too, if now empty

	}, nil
}

type buildOpts struct {
	tags      string
	ldflags   string
	keepDebug bool
	verbose   bool
}

func goBuild(out, dir string, p platform, o buildOpts) error {
	ld := "-s -w"
	if o.keepDebug {
		ld = ""
	}
	if o.ldflags != "" {
		ld = strings.TrimSpace(ld + " " + o.ldflags)
	}

	args := []string{"build", "-trimpath"}
	if ld != "" {
		args = append(args, "-ldflags", ld)
	}
	if o.tags != "" {
		args = append(args, "-tags", o.tags)
	}
	args = append(args, "-o", out, ".")

	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	// CGO off: a cross build needs no C toolchain, and the worker stays static.
	cmd.Env = append(os.Environ(), "GOOS="+p.os, "GOARCH="+p.arch, "CGO_ENABLED=0")

	if o.verbose {
		fmt.Fprintf(os.Stderr, "\n  cd %s && GOOS=%s GOARCH=%s go %s\n", dir, p.os, p.arch, strings.Join(args, " "))
	}

	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("go build for %s: %w\n%s", p, err, stderr.String())
	}
	return nil
}

func gzipTo(dst, src string) error {
	raw, err := os.ReadFile(src)
	if err != nil {
		return fmt.Errorf("read %s: %w", src, err)
	}
	f, err := os.Create(dst)
	if err != nil {
		return fmt.Errorf("create %s: %w", dst, err)
	}
	defer f.Close()

	zw, err := gzip.NewWriterLevel(f, gzip.BestCompression)
	if err != nil {
		return err
	}
	if _, err := zw.Write(raw); err != nil {
		return fmt.Errorf("compress worker: %w", err)
	}
	if err := zw.Close(); err != nil {
		return fmt.Errorf("compress worker: %w", err)
	}
	return f.Close()
}

func copyFile(src, dst string) error {
	raw, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	return os.WriteFile(dst, raw, 0o755)
}

func sizeOf(path string) string {
	info, err := os.Stat(path)
	if err != nil {
		return "?"
	}
	return fmt.Sprintf("%6.1f MB", float64(info.Size())/(1<<20))
}
