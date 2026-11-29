package wings

import (
	"context"
	"testing"
	"time"
)

// THE POINT: a restarted coordinator takes over its predecessor's jobs from the
// job store, input included, so one whose worker died with the coordinator is
// placed again and finishes — even with no workflow replay to fork it again.
// From the journal alone it had no input and waited for a fork that never came.
func TestARecoveredJobRunsWithoutBeingForkedAgain(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Target: InProcess(), Workers: 1, Dir: dir}
	first, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	p := submitSlow(t, first, time.Second)
	if !eventually(t, 10*time.Second, func() bool {
		first.mu.Lock()
		defer first.mu.Unlock()
		return !p.started.IsZero()
	}) {
		t.Fatal("the job never started")
	}
	id := p.job.ID
	abandon(t, first)

	second, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer func() {
		if err := second.Stop(context.Background()); err != nil {
			t.Errorf("Stop: %v", err)
		}
	}()
	second.mu.Lock()
	again := second.pending[id]
	second.mu.Unlock()
	if again == nil {
		t.Fatalf("the restarted coordinator does not know job %s", id)
	}
	select {
	case <-again.done:
		if again.res.Error != "" {
			t.Fatalf("the recovered job failed: %s", again.res.Error)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the recovered job never finished: it was not placed again")
	}
}
