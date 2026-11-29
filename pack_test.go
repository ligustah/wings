package wings

import (
	"testing"
	"time"
)

// THE POINT: when one worker's threads fit in the room the others have, the
// coordinator empties it — moving its queued jobs and having its running ones
// handed back — and retires it at once, long before its idle timeout, and
// every job still finishes.
func TestThreadsArePackedOntoFewerWorkers(t *testing.T) {
	defer func(d time.Duration) { packAfter = d }(packAfter)
	packAfter = 200 * time.Millisecond

	c := start(t, Config{Target: InProcess(), Workers: 2, Concurrency: 2,
		Scaling: Scaling{Min: 1, Max: 2, JobsPerWorker: 1, Interval: 50 * time.Millisecond, IdleTimeout: time.Hour}})

	// Three jobs for two slots grow the fleet to two workers. Once the short
	// one finishes, a thread on each, either worker with room for the other's.
	short := submitSlow(t, c, 2*time.Second)
	long := []*pendingJob{submitSlow(t, c, 8*time.Second), submitSlow(t, c, 8*time.Second)}
	spread := eventually(t, 20*time.Second, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		busy := 0
		for _, w := range c.workers {
			if w.available() && w.inflight > 0 {
				busy++
			}
		}
		return busy == 2
	})
	if !spread {
		t.Fatal("the fleet never grew to two busy workers")
	}
	if _, err := c.await(t.Context(), short); err != nil {
		t.Fatalf("await: %v", err)
	}
	packed := eventually(t, 10*time.Second, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return long[0].worker != nil && long[0].worker == long[1].worker
	})
	if !packed {
		c.mu.Lock()
		for _, w := range c.workers {
			t.Logf("%s: %d in flight, vacating %v", w.id, w.inflight, w.vacating)
		}
		c.mu.Unlock()
		t.Fatal("the two threads were never packed onto one worker")
	}
	if !eventually(t, 10*time.Second, func() bool { return c.Workers() == 1 }) {
		t.Fatalf("the emptied worker was not retired; %d workers", c.Workers())
	}
	for _, p := range long {
		if res, err := c.await(t.Context(), p); err != nil || res.Error != "" {
			t.Fatalf("a packed job did not finish: %v %s", err, res.Error)
		}
	}
	if n := c.metrics.view(t.Context(), time.Now()).Moves[movePacked]; n < 1 {
		t.Fatalf("%d packed moves counted; want the one", n)
	}
}

// THE POINT: a fleet at its floor is never packed — there is nothing to
// retire, so a move would only cost.
func TestAFleetAtItsFloorIsNotPacked(t *testing.T) {
	defer func(d time.Duration) { packAfter = d }(packAfter)
	packAfter = 100 * time.Millisecond

	c := start(t, Config{Target: InProcess(), Concurrency: 2,
		Scaling: Scaling{Min: 2, Max: 2, Interval: 50 * time.Millisecond, IdleTimeout: time.Hour}})
	if !eventually(t, 20*time.Second, func() bool { return c.Workers() == 2 }) {
		t.Fatalf("the fleet never reached its floor of two; %d", c.Workers())
	}
	// Two fill one worker and the third goes to the other; once the short one
	// is done, either worker has room for the other's thread.
	jobs := []*pendingJob{submitSlow(t, c, time.Second), submitSlow(t, c, 4*time.Second), submitSlow(t, c, 4*time.Second)}
	for _, p := range jobs {
		if _, err := c.await(t.Context(), p); err != nil {
			t.Fatalf("await: %v", err)
		}
	}
	if n := c.metrics.view(t.Context(), time.Now()).Moves[movePacked]; n != 0 {
		t.Fatalf("%d packed moves at the floor; want none", n)
	}
}
