package wings

import (
	"context"
	"strings"
	"testing"
	"time"
)

// THE POINT: a job handed to a worker that died a moment ago — picked
// before the coordinator knew — is moved to another, as its jobs are about
// to be, rather than failed. A forked thread that failed this way was its
// parent's to notice at the join, and a parent waiting on a channel the
// thread was to feed never got there.
func TestAJobHandedToAWorkerThatJustDiedIsMoved(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 2, Concurrency: 1, ReconnectTimeout: 2 * time.Second})
	ctx := c.Bind(t.Context())

	// The first worker is the one an idle fleet's pick lands on. Killed
	// without a word, so the coordinator finds out only by trying.
	c.mu.Lock()
	first := c.workers[0]
	c.mu.Unlock()
	if first.proc == nil {
		t.Fatal("no process to kill")
	}
	if err := first.proc.Kill(); err != nil {
		t.Fatalf("kill: %v", err)
	}
	_, _ = first.proc.Wait()

	got, err := double(ctx, 21)
	if err != nil {
		t.Fatalf("double: %v", err)
	}
	if got != 42 {
		t.Fatalf("got %d, want 42", got)
	}
	entries := awaitJournal(t, c, func(es []journalEntry) bool { return countKind(es, journalCompleted) >= 1 })
	var moved bool
	for _, e := range entries {
		if strings.Contains(e.Err, "could not hand it to "+first.id) {
			moved = true
		}
	}
	if !moved {
		t.Fatalf("the job was not moved off the dead worker it was handed to; journal: %+v", entries)
	}
}

// THE POINT: when the worker a job could not be handed to is the only one, the
// job waits for it to be given up on and replaced, rather than being sent to it
// again at once until its attempts run out before anyone noticed the loss.
func TestAJobRefusedByTheOnlyWorkerWaitsForItsReplacement(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	cloud := newFakeCloud(t)
	c, err := Start(t.Context(), Config{
		Target:           Remote(cloud.provisioner()),
		Dir:              t.TempDir(),
		Workers:          1,
		Concurrency:      1,
		ReconnectTimeout: 3 * time.Second,
		Scaling:          Scaling{Min: 1, Max: 1, Interval: 200 * time.Millisecond},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(context.Background())
	ctx := c.Bind(t.Context())

	// The worker dies without its machine saying so: the coordinator learns of it
	// only by trying, then by the reconnect timeout.
	cloud.mu.Lock()
	var m *fakeMachine
	for _, live := range cloud.live {
		m = live
	}
	cloud.mu.Unlock()
	m.mu.Lock()
	_ = m.proc.Kill()
	<-m.exited
	m.mu.Unlock()

	got, err := double(ctx, 21)
	if err != nil {
		t.Fatalf("double: %v", err)
	}
	if got != 42 {
		t.Fatalf("got %d, want 42", got)
	}
}
