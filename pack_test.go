package wings

import (
	"fmt"
	"log/slog"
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
	// A queue shorter than a boot does not grow the fleet, and a busy box can take
	// longer to boot the first worker than the short job runs.
	c.mu.Lock()
	c.bootTime = 0
	c.mu.Unlock()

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

// packFleet is a fleet of n workers of 6 slots, each with jobs long-running jobs
// that last checkpointed a minute ago.
func packFleet(n, jobs int, now time.Time) *Cluster {
	c := &Cluster{cfg: Config{Scaling: Scaling{Min: 1, Max: n}}, pending: map[string]*pendingJob{}, log: slog.New(slog.DiscardHandler)}
	for i := range n {
		w := &workerConn{id: fmt.Sprintf("w%02d", i), inflight: jobs, stats: &workerStats{Slots: 6}}
		c.workers = append(c.workers, w)
		for j := range jobs {
			id := fmt.Sprintf("%s-%d", w.id, j)
			c.pending[id] = &pendingJob{job: jobEnvelope{ID: id}, worker: w, weight: 1, done: make(chan struct{}),
				since: now.Add(-time.Hour), started: now.Add(-time.Hour), checkpointAt: now.Add(-time.Minute)}
		}
	}
	return c
}

func emptying(c *Cluster) (n int) {
	for _, w := range c.workers {
		if w.vacating {
			n++
		}
	}
	return n
}

// THE POINT: a half-empty fleet empties every worker it can do without at the
// same time, whether or not their threads can move right now, and keeps its choice.
func TestAHalfEmptyFleetEmptiesAllItCanSpare(t *testing.T) {
	now := time.Now()
	c := packFleet(24, 3, now)
	c.pack(now)
	if n := emptying(c); n != 0 {
		t.Fatalf("%d workers emptied before they were spare for %v", n, packAfter)
	}
	now = now.Add(packAfter)
	c.pack(now)
	// 72 jobs fill 12 workers of 6.
	if n := emptying(c); n != 12 {
		t.Fatalf("emptying %d of 24 workers, want 12", n)
	}
	picked := map[string]bool{}
	for _, w := range c.workers {
		picked[w.id] = w.vacating
	}
	for i := range 100 {
		c.pending[fmt.Sprintf("w%02d-0", i%24)].stateBytes += int64(i)
		c.pack(now.Add(time.Duration(i) * time.Second))
	}
	for _, w := range c.workers {
		if w.vacating != picked[w.id] {
			t.Fatalf("%s: emptying %v, was %v; the choice must settle", w.id, w.vacating, picked[w.id])
		}
	}
}

// THE POINT: a thread leaves a worker being emptied just after its checkpoint,
// not when it would redo a minute of work, and is asked for once, not every tick.
func TestThreadsLeaveAWorkerBeingEmptiedAsTheyCheckpoint(t *testing.T) {
	now := time.Now()
	c := packFleet(2, 2, now)
	c.pack(now)
	now = now.Add(packAfter)
	asked := func() (ids []string) {
		for id, p := range c.pending {
			if p.askedBack.Equal(now) {
				ids = append(ids, id)
			}
		}
		return ids
	}
	if c.pack(now); emptying(c) != 1 || len(asked()) != 0 {
		t.Fatalf("emptying %d workers, asked for %v; want one, and no thread yet", emptying(c), asked())
	}
	var fresh string
	for id, p := range c.pending {
		if p.worker.vacating {
			fresh = id
			p.checkpointAt = now
			break
		}
	}
	if c.pack(now); len(asked()) != 1 || asked()[0] != fresh {
		t.Fatalf("asked for %v, want %s, which just checkpointed", asked(), fresh)
	}
	now = now.Add(time.Second)
	if c.pack(now); len(asked()) != 0 {
		t.Fatalf("asked for %v again a second later", asked())
	}
}

// New work takes the room first: a worker no longer spare is filled again.
func TestAWorkerIsKeptWhenWorkTakesTheRoom(t *testing.T) {
	now := time.Now()
	c := packFleet(2, 2, now)
	c.pack(now)
	now = now.Add(packAfter)
	if c.pack(now); emptying(c) != 1 {
		t.Fatalf("emptying %d workers, want one", emptying(c))
	}
	for i := range 3 {
		id := fmt.Sprintf("new-%d", i)
		c.pending[id] = &pendingJob{job: jobEnvelope{ID: id}, done: make(chan struct{})}
	}
	if c.pack(now); emptying(c) != 0 {
		t.Fatal("still emptying a worker whose threads no longer fit elsewhere")
	}
}
