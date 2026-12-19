package wings

import (
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

// THE POINT: a running job that checkpoints is cheap to move, however long ago
// its history last grew: the next attempt resumes from the checkpoint. One that
// has neither written history nor checkpointed lately is not.
func TestACheckpointingJobIsCheapToPack(t *testing.T) {
	now := time.Now()
	c := &Cluster{}
	running := func() *pendingJob {
		return &pendingJob{done: make(chan struct{}), since: now.Add(-time.Hour), started: now.Add(-time.Hour), stateBytes: 600}
	}

	p := running()
	if _, ok := c.packCost(p, now, packAfter); ok {
		t.Error("an hour without history or a checkpoint was taken as cheap to move")
	}
	p.checkpointAt = now.Add(-2 * time.Second)
	if b, ok := c.packCost(p, now, packAfter); !ok || b != 600 {
		t.Errorf("checkpointed 2s ago: cost %d %v, want its 600 bytes, movable", b, ok)
	}
	p.checkpointAt = now.Add(-time.Minute)
	if _, ok := c.packCost(p, now, packAfter); ok {
		t.Error("a checkpoint a minute old was taken as cheap to move")
	}
}

// dueIn is a job running on w for an hour without a checkpoint, due to
// finish in left at the pace it has reported.
func dueIn(w *workerConn, now time.Time, left time.Duration) *pendingJob {
	p := &pendingJob{worker: w, weight: 1, done: make(chan struct{}),
		since: now.Add(-time.Hour), started: now.Add(-time.Hour), checkpointAt: now.Add(-15 * time.Minute)}
	minutes := int64(left / time.Minute)
	p.report = &flow.Report{Done: 100, Total: 100 + minutes}
	p.pace.note(0, 90, now.Add(-10*time.Minute))
	p.pace.note(0, 100, now)
	return p
}

// THE POINT: a thread that would redo a quarter of an hour is moved off a
// worker being emptied when that worker would otherwise idle around it for
// longer, and left where it is when it is about to finish.
func TestAThreadIsMovedWhenWaitingForItCostsMore(t *testing.T) {
	now := time.Now()
	c := &Cluster{}
	w := &workerConn{stats: &workerStats{Slots: 8}}

	long := dueIn(w, now, time.Hour)
	if got := c.worthRedoing(w, []*pendingJob{long}, now, packAfter); len(got) != 1 {
		t.Fatalf("picked %d, want the thread an hour from done: 8 slots idling an hour cost more than 15 minutes redone", len(got))
	}
	soon := dueIn(w, now, time.Minute)
	if got := c.worthRedoing(w, []*pendingJob{soon}, now, packAfter); len(got) != 0 {
		t.Fatal("picked a thread a minute from done: 8 slot-minutes idle cost less than 15 redone")
	}
	if got := c.worthRedoing(w, []*pendingJob{long, soon}, now, packAfter); len(got) != 1 || got[0] != long {
		t.Fatalf("picked %d, want only the thread due last", len(got))
	}
}

// THE POINT: what cannot be weighed is not moved: a thread with no estimate of
// when it finishes, or one that cannot move and holds the worker anyway.
func TestAThreadIsNotMovedForAWorkerKeptRegardless(t *testing.T) {
	now := time.Now()
	c := &Cluster{}
	w := &workerConn{stats: &workerStats{Slots: 8}}

	unknown := dueIn(w, now, time.Hour)
	unknown.report = &flow.Report{Done: 5}
	if got := c.worthRedoing(w, []*pendingJob{dueIn(w, now, time.Hour), unknown}, now, packAfter); len(got) != 0 {
		t.Fatal("moved a thread while another, of unknown length, may keep the worker longer")
	}

	stays := dueIn(w, now, 2*time.Hour)
	stays.since = now // just placed, so not moved again yet
	if got := c.worthRedoing(w, []*pendingJob{dueIn(w, now, time.Hour), stays}, now, packAfter); len(got) != 0 {
		t.Fatal("moved a thread off a worker another thread keeps for longer")
	}
}

// THE POINT: emptying asks a worker for a thread worth redoing back.
func TestEmptyingAsksForAThreadWorthRedoing(t *testing.T) {
	now := time.Now()
	c := packFleet(2, 1, now)
	c.pack(now)
	now = now.Add(packAfter)
	for _, p := range c.pending {
		*p = *dueIn(p.worker, now, time.Hour)
	}
	c.pack(now)
	for _, p := range c.pending {
		if p.worker.vacating && !p.askedBack.Equal(now) {
			t.Fatal("the thread on the worker being emptied, an hour from done, was not asked for")
		}
	}
}
