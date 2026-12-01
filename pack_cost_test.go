package wings

import (
	"testing"
	"time"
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
