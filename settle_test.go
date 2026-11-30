package wings

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

type sendAndMark struct {
	Values flow.Writer[int] `json:"values"`
	Marker string           `json:"marker"`
}

// sendsThenMarks sends one value, then leaves its process id where the test can
// find it.
var sendsThenMarks = flow.Define(func(ctx flow.Context, in sendAndMark) (int, error) {
	if err := in.Values.Send(ctx, 7); err != nil {
		return 0, err
	}
	if _, err := ctx.Effect(func() (int, error) {
		return 0, os.WriteFile(in.Marker, []byte(strconv.Itoa(os.Getpid())), 0o644)
	}); err != nil {
		return 0, err
	}
	return os.Getpid(), nil
}, flow.WithName("test.sendsThenMarks"))

// THE POINT: a job whose result is in but whose sends are still only on its
// worker is not settled, so when that worker dies the job runs again and the
// value still reaches its reader. Settled early, it would never run again, and
// the reader would wait forever for a value that died with the worker.
func TestAJobIsNotSettledBeforeItsSendsAreHome(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	release := make(chan struct{})
	pullHold = func(ctx context.Context) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	t.Cleanup(func() { pullHold = nil })

	c := start(t, Config{Target: LocalProcess(), Workers: 2, Concurrency: 1})
	marker := filepath.Join(t.TempDir(), "pid")

	done := make(chan error, 1)
	var got int
	go func() {
		done <- c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
			r, w := ctx.NewChannel[int]()
			f := ctx.Go(sendsThenMarks, sendAndMark{Values: w, Marker: marker})
			v, _, err := r.Recv(ctx)
			if err != nil {
				return err
			}
			got = v
			_, err = f.Await(ctx)
			return err
		})
	}()

	var pid int
	deadline := time.Now().Add(60 * time.Second)
	for pid == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the job never ran")
		}
		if b, err := os.ReadFile(marker); err == nil {
			pid, _ = strconv.Atoi(string(b))
		}
		time.Sleep(50 * time.Millisecond)
	}
	// Long enough for the result to reach the coordinator.
	time.Sleep(2 * time.Second)

	var victim *workerConn
	c.mu.Lock()
	for _, w := range c.workers {
		if w.proc != nil && w.proc.Pid == pid {
			victim = w
		}
	}
	c.mu.Unlock()
	if victim == nil {
		t.Fatalf("no worker runs as pid %d", pid)
	}
	if err := victim.proc.Kill(); err != nil {
		t.Fatalf("kill worker: %v", err)
	}
	close(release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(90 * time.Second):
		t.Fatal("the reader never got the value: the job settled with its send still only on the worker that died")
	}
	if got != 7 {
		t.Fatalf("got %d, want 7", got)
	}
}
