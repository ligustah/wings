//go:build unix

package wings

import (
	"log/slog"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

// THE POINT: a worker sent SIGUSR1 writes every goroutine's stack where the
// coordinator reads it over SSH, and keeps serving.
func TestAWorkerDumpsItsGoroutinesOnSignal(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	dumpGoroutinesOnSignal(slog.New(slog.DiscardHandler))
	if err := syscall.Kill(os.Getpid(), syscall.SIGUSR1); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		got, err := os.ReadFile(workerDumpPath())
		if err == nil && strings.Contains(string(got), "TestAWorkerDumpsItsGoroutinesOnSignal") {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no goroutine dump at %s: %v", workerDumpPath(), err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
