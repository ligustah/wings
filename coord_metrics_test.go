package wings

import (
	"testing"
	"time"
)

// THE POINT: a move is counted, by its reason, only when the thread lands on
// another machine than it ran on; the wait to start after it is told apart
// from a first start, and a settled thread's moves are recorded.
func TestMovesAreCountedOnlyBetweenMachines(t *testing.T) {
	c := start(t, Config{Target: InProcess(), Workers: 2, Concurrency: 1})

	p := submitSlow(t, c, 800*time.Millisecond)
	var from *workerConn
	if !eventually(t, 5*time.Second, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		from = p.worker
		return !p.started.IsZero()
	}) {
		t.Fatal("the job never started")
	}

	// Only the worker it is on may take it back: a move that lands there is
	// not a move between machines.
	c.mu.Lock()
	for _, w := range c.workers {
		if w != from {
			w.draining = true
		}
	}
	c.mu.Unlock()
	c.move(p, "test: same machine", moveRebalanced, false, false)

	// Now only the other worker may take it.
	c.mu.Lock()
	for _, w := range c.workers {
		w.draining = w == from
	}
	c.mu.Unlock()
	c.move(p, "test: another machine", moveOverdue, false, false)

	if _, err := c.await(t.Context(), p); err != nil {
		t.Fatalf("await: %v", err)
	}
	v := c.metrics.view(t.Context(), time.Now())
	if len(v.Moves) != 1 || v.Moves[moveOverdue] != 1 {
		t.Fatalf("moves %v; want the one to another machine, as overdue", v.Moves)
	}
	if v.StartWaits[moveOverdue].N != 1 || v.StartWaits[startAfterFirst].N != 1 {
		t.Fatalf("start waits %+v; want one first start and one after the overdue move", v.StartWaits)
	}
	if v.MovesPerJob.N != 1 || v.MovesPerJob.Max != 1 {
		t.Fatalf("moves per settled job %+v; want one job that moved once", v.MovesPerJob)
	}
}
