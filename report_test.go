package wings

import (
	"context"
	"testing"
	"time"

	"github.com/ligustah/durable_streams/dswire"
	"github.com/ligustah/wings/flow"
)

var sleepsUnderAHeartbeat = flow.Define(func(ctx flow.Context, d time.Duration) (string, error) {
	if err := ctx.Sleep(d); err != nil {
		return "", err
	}
	return "slept", nil
}, flow.WithName("test.sleepsUnderAHeartbeat"), flow.WithHeartbeatTimeout(time.Second))

// THE POINT: a coordinator taking over a worker learns from it where each job
// it holds is. A job waiting out a sleep is exempt from its heartbeat bound;
// without being told it waits, the new coordinator reads its silence as a stall
// and moves it, losing the work.
func TestATakenOverWorkerSaysWhatItsJobsWaitOn(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	cloud := newFakeCloud(t)
	dir := t.TempDir()
	first := startRemote(t, dir, cloud, 1)
	payload, err := dswire.EncodeRecord(dswire.ReflectCodec[time.Duration]{}, 6*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	p, err := first.submit(first.Bind(t.Context()), "test.sleepsUnderAHeartbeat", payload)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if !eventually(t, 20*time.Second, func() bool {
		first.mu.Lock()
		defer first.mu.Unlock()
		return p.blocked
	}) {
		t.Fatal("the job never reported its sleep")
	}
	id := p.job.ID
	abandon(t, first)

	second := startRemote(t, dir, cloud, 1)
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
	case <-time.After(30 * time.Second):
		t.Fatal("the job never finished")
	}
	second.mu.Lock()
	attempt, wait := again.job.Attempt, again.wait
	second.mu.Unlock()
	if again.res.Error != "" || attempt != 0 {
		t.Fatalf("the job ended on attempt %d (%q); want its first attempt, left to sleep", attempt, again.res.Error)
	}
	if wait != flow.WaitSleep {
		t.Fatalf("the new coordinator saw it wait on %q, want %q", wait, flow.WaitSleep)
	}
}
