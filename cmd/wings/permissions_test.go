package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ligustah/wings/cloud"
)

// TestHelperCommand stands in for gcloud and aws: it prints its arguments, and
// fails as a CLI does when told something already exists.
func TestHelperCommand(t *testing.T) {
	if os.Getenv("WINGS_HELPER_COMMAND") != "1" {
		return
	}
	args := os.Args[len(os.Args)-1]
	if args == "exists" {
		fmt.Fprintln(os.Stderr, "ERROR: (gcloud) Resource already exists in the project")
		os.Exit(1)
	}
	if args == "fail" {
		fmt.Fprintln(os.Stderr, "ERROR: permission denied")
		os.Exit(1)
	}
	fmt.Print("ran " + args)
	os.Exit(0)
}

func helper(arg string) []string {
	return []string{os.Args[0], "-test.run=^TestHelperCommand$", "--", arg}
}

// THE POINT: applied, each step runs once, and one that finds its work already
// done updates it or goes on, so setup can be run again; any other failure
// stops it. A step's file is written first, and its output kept where asked.
func TestSetupStepsRunAgainAndStopOnARealFailure(t *testing.T) {
	t.Setenv("WINGS_HELPER_COMMAND", "1")
	dir := t.TempDir()
	key := filepath.Join(dir, "key.json")
	policy := filepath.Join(dir, "policy.json")
	steps := []cloud.Step{
		{Why: "make", Argv: helper("exists"), IfExists: helper("update")},
		{Why: "skip", Argv: helper("exists"), Skippable: true},
		{Why: "file", File: policy, Content: "{}", Argv: helper("put")},
		{Why: "key", Argv: helper("key"), Output: key},
	}
	var out bytes.Buffer
	if err := runSteps(&out, steps); err != nil {
		t.Fatalf("runSteps: %v\n%s", err, out.String())
	}
	if b, _ := os.ReadFile(key); string(b) != "ran key" {
		t.Errorf("key file %q, want the command's output", b)
	}
	if b, _ := os.ReadFile(policy); string(b) != "{}" {
		t.Errorf("policy file %q", b)
	}
	if !strings.Contains(out.String(), "already there") {
		t.Errorf("no word that a step found its work done:\n%s", out.String())
	}

	err := runSteps(&out, []cloud.Step{{Why: "fails", Argv: helper("fail")}, {Why: "never", Argv: helper("never"), Output: key + ".2"}})
	if err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("a failing step: %v, want its error", err)
	}
	if _, err := os.Stat(key + ".2"); err == nil {
		t.Error("a step after the failure ran")
	}
}

// THE POINT: without -apply, setup only prints, naming the account and role it
// would make.
func TestPermissionsPrintsWithoutApply(t *testing.T) {
	var out bytes.Buffer
	if err := permissions([]string{"gcp", "-project", "p", "-name", "batch"}, &out); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"batch@p.iam.gserviceaccount.com", "projects/p/roles/batchCoordinator", "compute.instances.create"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q:\n%s", want, out.String())
		}
	}
	if err := permissions([]string{"gcp"}, &out); err == nil {
		t.Error("gcp without -project went ahead")
	}
	out.Reset()
	if err := permissions([]string{"aws", "-key", "k.json"}, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "put-user-policy") || !strings.Contains(out.String(), "create-access-key --user-name wings --output json > k.json") {
		t.Errorf("aws setup:\n%s", out.String())
	}
}

// THE POINT: a step's output can name what a later step acts on: applied, the
// later argument is that output; printed, it is a shell variable.
func TestAStepCanUseAnEarlierOnesOutput(t *testing.T) {
	t.Setenv("WINGS_HELPER_COMMAND", "1")
	got := filepath.Join(t.TempDir(), "got")
	steps := []cloud.Step{
		{Why: "find", Argv: helper("app-123"), Sets: "APP_ID"},
		{Why: "use", Argv: helper("$APP_ID"), Output: got},
	}
	var out bytes.Buffer
	if err := runSteps(&out, steps); err != nil {
		t.Fatalf("runSteps: %v\n%s", err, out.String())
	}
	if b, _ := os.ReadFile(got); string(b) != "ran ran app-123" {
		t.Errorf("the later step ran with %q, want the earlier one's output", b)
	}

	out.Reset()
	if err := permissions([]string{"azure", "-subscription", "s", "-location", "swedencentral"}, &out); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"APP_ID=$(az ad sp list", `--assignee "$APP_ID" --role wingsSizeReader --scope /subscriptions/s`,
		"--scopes /subscriptions/s/resourceGroups/wings --output json > wings-azure.json",
		"Microsoft.Compute/virtualMachines/write",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("azure setup lacks %q:\n%s", want, out.String())
		}
	}
	if err := permissions([]string{"azure", "-location", "x"}, &out); err == nil {
		t.Error("azure without -subscription went ahead")
	}
}
