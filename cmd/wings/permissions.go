package main

import (
	"bytes"
	"cmp"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"

	"github.com/ligustah/wings/aws"
	"github.com/ligustah/wings/azure"
	"github.com/ligustah/wings/cloud"
	"github.com/ligustah/wings/gcp"
)

const permissionsUsage = `Usage:
  wings permissions gcp -project <project> [-name wings] [-key key.json] [-apply]
  wings permissions aws [-name wings] [-key key.json] [-apply]
  wings permissions azure -subscription <id> -location <region> [-resource-group wings]
                          [-name wings] [-key wings-azure.json] [-apply]

Prints the commands that make a cloud identity holding exactly what a wings
coordinator needs: a service account with a custom role on GCP, an IAM user with
an inline policy on AWS, a service principal with two custom roles on Azure.
They run as whoever the gcloud, aws or az CLI is logged in as, who must be
allowed to create those. Nothing changes without -apply.

Flags:
  -project  GCP project (gcp only)
  -subscription, -location, -resource-group
            Azure subscription, region and resource group (azure only)
  -name     name of the service account, IAM user or service principal (default "wings")
  -key      also create a key for it, written to this file; on Azure always,
            by default to <name>-azure.json
  -apply    run the commands instead of printing them
`

func permissions(args []string, out io.Writer) error {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return errors.New("name a provider: gcp, aws or azure\n\n" + permissionsUsage)
	}
	provider := args[0]
	fs := flag.NewFlagSet("permissions", flag.ContinueOnError)
	fs.SetOutput(out)
	fs.Usage = func() { fmt.Fprint(out, permissionsUsage) }
	project := fs.String("project", "", "GCP project")
	subscription := fs.String("subscription", "", "Azure subscription")
	location := fs.String("location", "", "Azure region")
	rg := fs.String("resource-group", "wings", "Azure resource group")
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
	case "azure":
		if *subscription == "" || *location == "" {
			return errors.New("-subscription and -location are required for azure")
		}
		steps = azure.Setup(*subscription, *rg, *location, *name, cmp.Or(*key, *name+"-azure.json"))
	default:
		return fmt.Errorf("no setup for provider %q; wings knows gcp, aws and azure", provider)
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
		if s.Sets != "" {
			line = s.Sets + "=$(" + line + ")"
		}
		fmt.Fprintln(out, line)
	}
}

func runSteps(out io.Writer, steps []cloud.Step) error {
	vars := map[string]string{}
	for _, s := range steps {
		s.Argv = slices.Clone(s.Argv)
		for i, a := range s.Argv {
			if v, ok := vars[strings.TrimPrefix(a, "$")]; ok && strings.HasPrefix(a, "$") {
				s.Argv[i] = v
			}
		}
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
		if s.Sets != "" {
			vars[s.Sets] = strings.TrimSpace(string(got))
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
		if name, ok := strings.CutPrefix(a, "$"); ok && isVarName(name) {
			parts[i] = `"` + a + `"`
			continue
		}
		if a == "" || strings.ContainsAny(a, " \t'\"$`\\|&;<>()*?[]#~{}") {
			a = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
		}
		parts[i] = a
	}
	return strings.Join(parts, " ")
}

func isVarName(s string) bool {
	return s != "" && strings.Trim(s, "ABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789") == ""
}
