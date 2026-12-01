package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"

	"github.com/ligustah/wings/aws"
	"github.com/ligustah/wings/cloud"
	"github.com/ligustah/wings/gcp"
)

const permissionsUsage = `Usage:
  wings permissions gcp -project <project> [-name wings] [-key key.json] [-apply]
  wings permissions aws [-name wings] [-key key.json] [-apply]

Prints the commands that make a cloud identity holding exactly what a wings
coordinator needs: a service account with a custom role on GCP, an IAM user with
an inline policy on AWS. They run as whoever the gcloud or aws CLI is logged in
as, who must be allowed to create those. Nothing changes without -apply.

Flags:
  -project  GCP project (gcp only)
  -name     name of the service account or IAM user (default "wings")
  -key      also create a key for it, written to this file
  -apply    run the commands instead of printing them
`

func permissions(args []string, out io.Writer) error {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return errors.New("name a provider: gcp or aws\n\n" + permissionsUsage)
	}
	provider := args[0]
	fs := flag.NewFlagSet("permissions", flag.ContinueOnError)
	fs.SetOutput(out)
	fs.Usage = func() { fmt.Fprint(out, permissionsUsage) }
	project := fs.String("project", "", "GCP project")
	name := fs.String("name", "wings", "service account or IAM user name")
	key := fs.String("key", "", "write a key for it to this file")
	apply := fs.Bool("apply", false, "run the commands")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	var steps []cloud.Step
	switch provider {
	case "gcp":
		if *project == "" {
			return errors.New("-project is required for gcp")
		}
		steps = gcp.Setup(*project, *name, *key)
	case "aws":
		steps = aws.Setup(*name, *key)
	default:
		return fmt.Errorf("no setup for provider %q; wings knows gcp and aws", provider)
	}
	if !*apply {
		printSteps(out, steps)
		return nil
	}
	return runSteps(out, steps)
}

func printSteps(out io.Writer, steps []cloud.Step) {
	fmt.Fprintln(out, "# Run these, or pass -apply to have wings run them.")
	for _, s := range steps {
		fmt.Fprintf(out, "\n# %s\n", s.Why)
		if s.File != "" {
			fmt.Fprintf(out, "cat > %s <<'EOF'\n%sEOF\n", s.File, s.Content)
		}
		line := shellLine(s.Argv)
		if s.Output != "" {
			line += " > " + s.Output
		}
		if s.IfExists != nil {
			line += " \\\n  || " + shellLine(s.IfExists)
		}
		fmt.Fprintln(out, line)
	}
}

func runSteps(out io.Writer, steps []cloud.Step) error {
	for _, s := range steps {
		fmt.Fprintf(out, "%s: %s\n", s.Why, shellLine(s.Argv))
		if s.File != "" {
			if err := os.WriteFile(s.File, []byte(s.Content), 0o644); err != nil {
				return err
			}
		}
		got, err := run(s.Argv)
		if err != nil && strings.Contains(strings.ToLower(string(got)), "already exists") {
			switch {
			case s.IfExists != nil:
				fmt.Fprintf(out, "  already there; %s\n", shellLine(s.IfExists))
				got, err = run(s.IfExists)
			case s.Skippable:
				fmt.Fprintln(out, "  already there")
				continue
			}
		}
		if err != nil {
			return fmt.Errorf("%s: %w\n%s", shellLine(s.Argv), err, got)
		}
		if s.Output != "" {
			if err := os.WriteFile(s.Output, got, 0o600); err != nil {
				return err
			}
			fmt.Fprintf(out, "  wrote %s\n", s.Output)
		}
	}
	return nil
}

func run(argv []string) ([]byte, error) {
	var stdout, stderr bytes.Buffer
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	if err != nil {
		return append(stdout.Bytes(), stderr.Bytes()...), err
	}
	return stdout.Bytes(), nil
}

func shellLine(argv []string) string {
	parts := make([]string, len(argv))
	for i, a := range argv {
		if a == "" || strings.ContainsAny(a, " \t'\"$`\\|&;<>()*?[]#~{}") {
			a = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
		}
		parts[i] = a
	}
	return strings.Join(parts, " ")
}
