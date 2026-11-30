package wings

import (
	"context"
	"github.com/ligustah/durable_streams/dswire"
	"github.com/ligustah/wings/flow"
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

// THE POINT: a recovered thread of run code whose fork never reached its
// parent's history cannot be reached by replaying it, so it is not placed; it
// waits for the resumed run to fork it again, rather than failing its replay.
func TestARecoveredThreadWhoseForkIsNotOnRecordWaitsToBeForkedAgain(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Target: InProcess(), Workers: 1, Dir: dir}
	first, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	job := jobEnvelope{
		ID: "lost-fork", Run: "test.spawnsASlowChild", Thread: "main.0",
		Root: flow.Root{Workflow: "test.spawnsASlowChild"}, Lineage: []string{"main", "main.0"},
	}
	origin := flow.Origin{Run: job.Run, Thread: job.Thread}
	if err := <-first.openJobs.put(jobRecord{Job: job, Origin: origin}); err != nil {
		t.Fatal(err)
	}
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
	p := second.pending[job.ID]
	var incomplete bool
	var on *workerConn
	if p != nil {
		incomplete, on = p.incomplete, p.worker
	}
	second.mu.Unlock()
	if p == nil {
		t.Fatal("the job was not recovered")
	}
	if !incomplete || on != nil {
		t.Fatalf("incomplete %v, on %v: want it held for the fork", incomplete, on)
	}
}

// THE POINT: a job is recorded before it is sent, so a coordinator that dies in
// between leaves a record of a job its worker never got. The next coordinator
// looks in that worker's job stream, finds it missing, and places it again
// rather than wait on it forever.
func TestAJobRecordedButNeverSentIsPlacedAgain(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	cloud := newFakeCloud(t)
	dir := t.TempDir()
	first := startRemote(t, dir, cloud, 1)
	payload, err := dswire.EncodeRecord(dswire.ReflectCodec[time.Duration]{}, 10*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	w := first.fleet()[0]
	job := jobEnvelope{ID: "never-sent", Func: "test.slow", Payload: payload}
	if err := <-first.openJobs.put(jobRecord{
		Job: job, Worker: w.id, Ran: map[int]string{0: w.id}, Placed: true, At: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	abandon(t, first)

	second := startRemote(t, dir, cloud, 1)
	defer func() {
		if err := second.Stop(context.Background()); err != nil {
			t.Errorf("Stop: %v", err)
		}
	}()
	second.mu.Lock()
	p := second.pending[job.ID]
	second.mu.Unlock()
	if p == nil {
		t.Fatal("the job was not recovered")
	}
	select {
	case <-p.done:
		if p.res.Error != "" {
			t.Fatalf("the job failed: %s", p.res.Error)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the job never ran: it was taken to be on a worker that never got it")
	}
}
