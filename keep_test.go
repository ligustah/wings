package wings

import (
	"context"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// THE POINT: a coordinator's warnings outlive the terminal they were printed to,
// and a run that ends cleanly leaves no crash file behind.
func TestACoordinatorKeepsItsWarnings(t *testing.T) {
	dir := t.TempDir()
	c, err := Start(t.Context(), Config{Target: InProcess(), Dir: dir})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	c.log.Warn("wings: a warning worth keeping", "n", 7)
	c.log.Info("wings: a line not worth keeping")
	crashes, _ := filepath.Glob(filepath.Join(dir, "crash-*.log"))
	if len(crashes) != 1 {
		t.Fatalf("a running coordinator has %d crash files, want 1", len(crashes))
	}
	if err := c.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	kept, err := os.ReadFile(filepath.Join(dir, errorLogName))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(kept), "a warning worth keeping") || !strings.Contains(string(kept), "n=7") {
		t.Fatalf("the warning was not kept:\n%s", kept)
	}
	if strings.Contains(string(kept), "not worth keeping") {
		t.Fatalf("an info line was kept:\n%s", kept)
	}
	if crashes, _ := filepath.Glob(filepath.Join(dir, "crash-*.log")); len(crashes) != 0 {
		t.Fatalf("a clean stop left %v", crashes)
	}
}

// THE POINT: a stall's goroutines are kept on disk for reading after the fact,
// once per stretch, not once per watch tick.
func TestAStallKeepsItsGoroutines(t *testing.T) {
	dir := t.TempDir()
	log, k := keepErrors(dir, slog.New(slog.DiscardHandler))
	defer k.close()
	k.dumpStall(log, "the store is stuck")
	k.dumpStall(log, "the store is still stuck")

	dumps, err := filepath.Glob(filepath.Join(dir, "stall-*.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if len(dumps) != 1 {
		t.Fatalf("%d stall dumps kept, want 1: %v", len(dumps), dumps)
	}
	got, err := os.ReadFile(dumps[0])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(got), "the store is stuck") || !strings.Contains(string(got), "TestAStallKeepsItsGoroutines") {
		t.Fatalf("the stall dump does not hold why and the stacks:\n%.400s", got)
	}
	kept, err := os.ReadFile(filepath.Join(dir, errorLogName))
	if err != nil || !strings.Contains(string(kept), dumps[0]) {
		t.Fatalf("wings.log does not name the dump (%v):\n%s", err, kept)
	}
}

// THE POINT: a crash's message and stacks are kept on disk, however far they
// scroll past in the terminal.
func TestACrashIsKeptOnDisk(t *testing.T) {
	if dir := os.Getenv("WINGS_TEST_CRASH_DIR"); dir != "" {
		keepErrors(dir, slog.Default())
		panic("a deliberate crash")
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestACrashIsKeptOnDisk$")
	cmd.Env = append(os.Environ(), "WINGS_TEST_CRASH_DIR="+dir)
	if out, err := cmd.CombinedOutput(); err == nil {
		t.Fatalf("the crashing process exited cleanly:\n%s", out)
	}
	crashes, _ := filepath.Glob(filepath.Join(dir, "crash-*.log"))
	if len(crashes) != 1 {
		t.Fatalf("found %d crash files, want 1", len(crashes))
	}
	kept, err := os.ReadFile(crashes[0])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(kept), "panic: a deliberate crash") || !strings.Contains(string(kept), "goroutine ") {
		t.Fatalf("the crash file does not hold the crash:\n%s", kept)
	}
}

// runsOnly is a machine that answers Run with out, and records the command.
type runsOnly struct {
	Machine
	out string
	ran string
}

func (m *runsOnly) Run(_ context.Context, cmd string) (string, error) {
	m.ran = cmd
	return m.out, nil
}

// THE POINT: a stalled worker's goroutines are read over its machine's shell
// and kept beside the coordinator's, since a stalled pull may be stuck on the
// worker's side.
func TestAStalledWorkersGoroutinesAreKept(t *testing.T) {
	dir := t.TempDir()
	log, k := keepErrors(dir, slog.New(slog.DiscardHandler))
	defer k.close()
	m := &runsOnly{out: "goroutine 1 [running]:\nmain.serve()"}
	c := &Cluster{ctx: t.Context(), log: log, kept: k}
	c.dumpWorkerStall(&workerConn{id: "w1", machine: m})

	if !strings.Contains(m.ran, "-USR1") || !strings.Contains(m.ran, workerDumpName) {
		t.Fatalf("the worker was asked %q; want it signalled and its dump read", m.ran)
	}
	dumps, err := filepath.Glob(filepath.Join(dir, "stall-*-worker-w1.txt"))
	if err != nil || len(dumps) != 1 {
		t.Fatalf("worker dumps kept: %v (%v)", dumps, err)
	}
	if got, _ := os.ReadFile(dumps[0]); string(got) != m.out {
		t.Fatalf("the kept dump is %q, want the worker's", got)
	}
}
