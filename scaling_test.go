package wings

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ligustah/durable_streams/dsclient"
	"github.com/ligustah/durable_streams/dswire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ligustah/wings/flow"
)

// whereRun waits and then says which worker it ran on.
var whereRun = flow.Define(func(ctx flow.Context, d time.Duration) (string, error) {
	select {
	case <-time.After(d):
		return jobFrom(ctx).node.id, nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}, flow.WithName("test.where"))

// THE POINT: a job is given its worker when it is submitted, so a worker that
// arrives after that — a scale-up, or the replacement for a preempted machine —
// would otherwise find nothing addressed to it and sit idle while the first
// worker worked through a queue built for one. Seen for real: a replacement
// VM that ran zero of the thirty jobs its predecessor had left.
func TestQueuedWorkMovesToAWorkerThatArrivesLater(t *testing.T) {
	c := start(t, Config{
		Target:      InProcess(),
		Concurrency: 1,
		Scaling: Scaling{
			Min:           1,
			Max:           2,
			JobsPerWorker: 4,
			Interval:      50 * time.Millisecond,
			IdleTimeout:   time.Hour,
		},
	})

	// Twelve jobs of 400ms: nearly five seconds for one worker, all of it
	// queued on the only worker there is at submit.
	in := make([]time.Duration, 12)
	for i := range in {
		in[i] = 400 * time.Millisecond
	}
	done := make(chan []string, 1)
	go func() {
		got, err := mapOn(t.Context(), c, whereRun, in)
		if err != nil {
			t.Errorf("Map: %v", err)
		}
		done <- got
	}()

	if !eventually(t, 20*time.Second, func() bool { return c.Workers() > 1 }) {
		t.Fatalf("the cluster never scaled up; still %d worker(s)", c.Workers())
	}

	var got []string
	select {
	case got = <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("Map never finished")
	}
	if len(got) != len(in) {
		t.Fatalf("got %d results, want %d", len(got), len(in))
	}

	ran := map[string]int{}
	for _, w := range got {
		ran[w]++
	}
	if len(ran) < 2 {
		t.Fatalf("every job ran on %v; the worker that arrived later was given nothing", ran)
	}

	// And the record says what happened to the moved ones, and that the move
	// was for balance rather than on suspicion.
	moved := 0
	for _, e := range readJournal(t, c) {
		if e.Kind == journalRedispatch && strings.Contains(e.Err, "rebalanced") {
			moved++
		}
	}
	if moved == 0 {
		t.Error("the journal records no rebalance, yet both workers ran jobs")
	}
}

// submitSlow puts one bare slow job on the cluster and returns its handle.
func submitSlow(t *testing.T, c *Cluster, d time.Duration) *pendingJob {
	t.Helper()
	payload, err := dswire.EncodeRecord(dswire.ReflectCodec[time.Duration]{}, d)
	if err != nil {
		t.Fatal(err)
	}
	p, err := c.submit(c.Bind(t.Context()), "test.slow", payload)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	return p
}

// THE POINT: a job waiting on a channel holds no slot, so it is not demand: a
// fleet whose work is all waiting does not grow. Seen for real: three VMs up for
// fifteen minutes that never ran a job, because blocked forks counted as backlog.
func TestWaitingJobsDoNotGrowTheFleet(t *testing.T) {
	c := start(t, Config{
		Target:      InProcess(),
		Concurrency: 1,
		Scaling: Scaling{
			Min:           1,
			Max:           4,
			JobsPerWorker: 1,
			Interval:      time.Second,
			IdleTimeout:   time.Hour,
		},
	})

	const n = 4
	ran := make(chan error, 1)
	go func() {
		ran <- c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
			var outs []flow.Writer[int]
			var waits []*flow.Future[int]
			for range n {
				r, w := ctx.NewChannel[int]()
				outs = append(outs, w)
				waits = append(waits, ctx.Go(sums, feed{Values: r}))
			}
			if err := ctx.Sleep(4 * time.Second); err != nil {
				return err
			}
			for _, w := range outs {
				if err := w.Close(ctx); err != nil {
					return err
				}
			}
			for _, f := range waits {
				if _, err := f.Await(ctx); err != nil {
					return err
				}
			}
			return nil
		})
	}()

	blocked := eventually(t, 10*time.Second, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		waiting := 0
		for _, p := range c.pending {
			if p.blocked {
				waiting++
			}
		}
		return waiting == n
	})
	if !blocked {
		t.Fatal("the consumers never reported waiting on their channels")
	}
	for range 3 {
		time.Sleep(time.Second)
		if got := c.Workers(); got != 1 {
			t.Fatalf("%d workers for %d jobs that are all waiting; want the floor of 1", got, n)
		}
	}
	if err := <-ran; err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// A move for balance is not an attempt the job used up: nothing ran on the
// worker it left. A job moved as many times as the attempt limit must not fail.
func TestRebalancingDoesNotSpendAttempts(t *testing.T) {
	c := start(t, Config{Target: InProcess(), Workers: 1, Concurrency: 1, MaxAttempts: 2})

	// One job the worker is busy with, one queued behind it and never begun.
	first := submitSlow(t, c, 800*time.Millisecond)
	queued := submitSlow(t, c, 10*time.Millisecond)

	// Moved twice, for balance, which with MaxAttempts of 2 would have failed
	// the job had the moves counted. There is only one worker, so the move
	// lands it back where it was, which is fine for the arithmetic under test.
	for range 2 {
		c.move(queued, "rebalanced: test", moveRebalanced, false, false)
	}

	if res, err := c.await(t.Context(), queued); err != nil {
		t.Fatalf("await: %v", err)
	} else if res.Error != "" {
		t.Fatalf("a job moved for balance failed: %s", res.Error)
	}
	if _, err := c.await(t.Context(), first); err != nil {
		t.Fatalf("await first: %v", err)
	}
}

// Losing the node under a running job is not the job's fault: an infra move
// lifts the give-up ceiling in step with the attempt it adds, so a job whose
// machines keep vanishing resumes from its checkpoint instead of exhausting its
// budget. Charged only when the job itself is suspect.
func TestInfraLossDoesNotSpendAttempts(t *testing.T) {
	c := start(t, Config{Target: InProcess(), Workers: 1, Concurrency: 1, MaxAttempts: 2})

	p := submitSlow(t, c, 800*time.Millisecond)

	// Placed on the one worker before we start moving it, or the moves are no-ops.
	if !eventually(t, 5*time.Second, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return p.placed
	}) {
		t.Fatal("the job was never placed")
	}

	// Moved as an infrastructure loss three times — past MaxAttempts of 2, which
	// would have failed the job had the moves been charged. One worker, so each
	// move lands it back where it was.
	for range 3 {
		c.move(p, "machine is gone: test", moveLost, true, true)
	}

	if res, err := c.await(t.Context(), p); err != nil {
		t.Fatalf("await: %v", err)
	} else if res.Error != "" {
		t.Fatalf("a job moved for infrastructure loss failed: %s", res.Error)
	}
}

func TestScalingWantClampsToBounds(t *testing.T) {
	s := Scaling{Min: 2, Max: 6, JobsPerWorker: 4}.withDefaults(0)

	for _, tc := range []struct {
		outstanding, want int
		why               string
	}{
		{0, 2, "an empty queue still holds the floor"},
		{1, 2, "one job cannot go below the floor"},
		{8, 2, "8/4 is 2, which is the floor anyway"},
		{9, 3, "9/4 rounds UP to 3; a partial batch still needs a worker"},
		{12, 3, "12/4 is exactly 3"},
		{24, 6, "24/4 is 6, the ceiling"},
		{1000, 6, "the ceiling is a spend limit, not a suggestion"},
	} {
		if got := s.want(tc.outstanding); got != tc.want {
			t.Errorf("want(%d) = %d, want %d — %s", tc.outstanding, got, tc.want, tc.why)
		}
	}
}

// THE POINT: rounding down would leave a queue permanently unserved. With
// JobsPerWorker=10 and 9 jobs outstanding, 9/10 truncates to zero workers, and
// nothing would ever pick the work up.
func TestScalingRoundsUpSoAPartialBatchIsStillServed(t *testing.T) {
	s := Scaling{Min: 0, Max: 10, JobsPerWorker: 10}.withDefaults(0)

	if got := s.want(9); got != 1 {
		t.Fatalf("want(9) with JobsPerWorker=10 is %d; a partial batch must still get a worker", got)
	}
	if got := s.want(11); got != 2 {
		t.Fatalf("want(11) = %d, want 2", got)
	}
}

// Min below 1 must become 1: with zero workers there is nothing to send the
// first job to, and the cluster would refuse work until a tick happened to
// raise it.
func TestScalingFloorIsAtLeastOne(t *testing.T) {
	s := Scaling{Max: 4}.withDefaults(0)
	if s.Min != 1 {
		t.Errorf("Min defaulted to %d, want 1", s.Min)
	}
	if got := s.want(0); got != 1 {
		t.Errorf("want(0) = %d, want 1", got)
	}
}

// THE POINT: a worker with four slots carries four jobs at once. A policy that
// did not know that asked for a machine per queued job, and a backlog of forty
// on a cloud target became forty VMs where ten would have done.
func TestJobsPerWorkerDefaultsToConcurrency(t *testing.T) {
	s := Scaling{Max: 100}.withDefaults(4)
	if s.JobsPerWorker != 4 {
		t.Fatalf("JobsPerWorker defaulted to %d with Concurrency 4, want 4", s.JobsPerWorker)
	}
	if got := s.want(40); got != 10 {
		t.Fatalf("want(40) with four slots per worker = %d, want 10", got)
	}

	// Set explicitly, it stands: the caller may know the work is memory-bound
	// and a slot is not a job's worth of machine.
	s = Scaling{Max: 100, JobsPerWorker: 1}.withDefaults(4)
	if s.JobsPerWorker != 1 {
		t.Fatalf("an explicit JobsPerWorker of 1 became %d", s.JobsPerWorker)
	}

	// And with Concurrency left to the worker there is nothing to derive it
	// from, so it is the conservative 1.
	if s := (Scaling{Max: 100}).withDefaults(0); s.JobsPerWorker != 1 {
		t.Fatalf("JobsPerWorker defaulted to %d with no Concurrency, want 1", s.JobsPerWorker)
	}
}

func TestScalingDisabledByDefault(t *testing.T) {
	var s Scaling
	if s.enabled() {
		t.Error("the zero Scaling must be off")
	}
	if got := s.initialWorkers(7); got != 7 {
		t.Errorf("with scaling off the configured worker count must stand; got %d, want 7", got)
	}
}

func TestScalingValidation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		s       Scaling
		wantErr bool
	}{
		{"zero value is inert", Scaling{}, false},
		{"max below min", Scaling{Min: 5, Max: 2}, true},
		{"negative min", Scaling{Min: -1, Max: 4}, true},
		{"negative jobs per worker", Scaling{Max: 4, JobsPerWorker: -3}, true},
		{"sane", Scaling{Min: 1, Max: 4, JobsPerWorker: 2}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.s.validate()
			if tc.wantErr && err == nil {
				t.Error("want an error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Errorf("want no error, got %v", err)
			}
		})
	}
}

func TestStartRejectsImpossibleScaling(t *testing.T) {
	_, err := Start(t.Context(), Config{
		Target:  InProcess(),
		Dir:     t.TempDir(),
		Scaling: Scaling{Min: 4, Max: 2},
	})
	if err == nil {
		t.Fatal("want an error for Max below Min")
	}
}

// THE POINT: the policy is expressed in the queue, and carrying it out goes
// through the same launch path as the initial workers — so this test is about
// the whole mechanism, not the arithmetic.
func TestAutoscaleAddsWorkersUnderLoad(t *testing.T) {
	c := start(t, Config{
		Target:      InProcess(),
		Concurrency: 1,
		Scaling: Scaling{
			Min:           1,
			Max:           4,
			JobsPerWorker: 2,
			Interval:      50 * time.Millisecond,
			IdleTimeout:   time.Hour, // never scale down during this test
		},
	})

	if got := c.Workers(); got != 1 {
		t.Fatalf("started with %d workers, want the floor of 1", got)
	}

	// Enough slow work that the queue clearly calls for more than one worker.
	in := make([]time.Duration, 16)
	for i := range in {
		in[i] = 400 * time.Millisecond
	}

	done := make(chan []string, 1)
	go func() {
		got, err := mapOn(t.Context(), c, slow, in)
		if err != nil {
			t.Errorf("Map: %v", err)
		}
		done <- got
	}()

	if !eventually(t, 20*time.Second, func() bool { return c.Workers() > 1 }) {
		t.Fatalf("the cluster never scaled up; still %d worker(s) with %d outstanding",
			c.Workers(), c.Outstanding())
	}

	select {
	case got := <-done:
		if len(got) != len(in) {
			t.Fatalf("got %d results, want %d", len(got), len(in))
		}
		for i, g := range got {
			if g != "finished" {
				t.Fatalf("result %d is %q; scaling lost a job", i, g)
			}
		}
	case <-time.After(60 * time.Second):
		t.Fatal("Map never finished while autoscaling")
	}

	if got := c.Workers(); got > 4 {
		t.Errorf("scaled to %d workers, above the Max of 4", got)
	}
}

// Idle workers must be given back, or a burst leaves a cluster permanently at
// its high-water mark — which on a cloud target is a bill.
func TestAutoscaleRetiresIdleWorkers(t *testing.T) {
	c := start(t, Config{
		Target:      InProcess(),
		Concurrency: 1,
		Scaling: Scaling{
			Min:           1,
			Max:           4,
			JobsPerWorker: 1,
			Interval:      50 * time.Millisecond,
			IdleTimeout:   200 * time.Millisecond,
		},
	})

	in := make([]time.Duration, 8)
	for i := range in {
		in[i] = 150 * time.Millisecond
	}
	if _, err := mapOn(t.Context(), c, slow, in); err != nil {
		t.Fatalf("Map: %v", err)
	}

	if !eventually(t, 20*time.Second, func() bool { return c.Workers() == 1 }) {
		t.Fatalf("idle workers were never retired; still %d, want the floor of 1", c.Workers())
	}

	// And the cluster must still work afterwards.
	got, err := double(c.Bind(t.Context()), 21)
	if err != nil {
		t.Fatalf("Call after scale-down: %v", err)
	}
	if got != 42 {
		t.Fatalf("got %d, want 42", got)
	}
}

// THE POINT: deleting a retired machine takes a cloud most of a minute, and work
// that arrives meanwhile is answered with a scale-up at once rather than after the
// delete; the machine still deleting bills, so it still counts against Max. Seen
// for real: an epoch's jobs waited 28s behind one VM's delete.
func TestAScaleUpDoesNotWaitOnAMachineBeingDeleted(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	cloud := newFakeCloud(t)
	cloud.deleteGate = make(chan struct{})
	c, err := Start(t.Context(), Config{
		Target:      Remote(cloud.provisioner()),
		Dir:         t.TempDir(),
		Concurrency: 1,
		Scaling: Scaling{
			Min:           1,
			Max:           3,
			JobsPerWorker: 1,
			Interval:      50 * time.Millisecond,
			IdleTimeout:   200 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = c.Stop(context.Background()) })
	t.Cleanup(func() { close(cloud.deleteGate) })

	busy := func(n int) []time.Duration {
		in := make([]time.Duration, n)
		for i := range in {
			in[i] = 2 * time.Second
		}
		return in
	}
	if _, err := mapOn(t.Context(), c, slow, busy(2)); err != nil {
		t.Fatalf("Map: %v", err)
	}
	if !eventually(t, 20*time.Second, func() bool {
		cloud.mu.Lock()
		defer cloud.mu.Unlock()
		return cloud.deleting > 0
	}) {
		t.Fatal("the idle second worker was never retired")
	}

	done := make(chan error, 1)
	go func() {
		_, err := mapOn(t.Context(), c, slow, busy(3))
		done <- err
	}()
	if !eventually(t, 20*time.Second, func() bool { return c.Workers() == 2 }) {
		t.Fatalf("no scale-up while a retired machine was still being deleted; %d worker(s)", c.Workers())
	}
	// Held a little longer, so a scale-up past Max would have been made by now.
	time.Sleep(time.Second)
	if n := cloud.existing(); n > 3 {
		t.Errorf("%d machines billing, above the Max of 3", n)
	}
	if err := <-done; err != nil {
		t.Fatalf("Map: %v", err)
	}
}

// THE POINT: a pass over a worker's catalog that was under way when the worker
// was retired, or after it said its machine is being taken back, fails against
// its closed machine; that is no news, so it is not warned about, while the same
// failure on a worker still in the fleet is.
func TestAnOutputErrorFromAWorkerNoLongerInTheFleetIsNotWarned(t *testing.T) {
	var buf bytes.Buffer
	leaving := &workerConn{id: "leaving"}
	leaving.dead.Store(true)
	c := &Cluster{ctx: t.Context(), log: slog.New(slog.NewTextHandler(&buf, nil)),
		workers: []*workerConn{{id: "kept"}, leaving}}
	refused := errors.New("connection refused")

	for _, gone := range []string{"retired", "leaving"} {
		_ = c.onOutputError(dsclient.MirrorCandidate{Source: gone}, refused)
		c.onDiscoveryDegraded(gone, refused)
	}
	if buf.Len() != 0 {
		t.Fatalf("warned about a worker that is gone: %s", buf.String())
	}
	_ = c.onOutputError(dsclient.MirrorCandidate{Source: "kept"}, refused)
	if !strings.Contains(buf.String(), "worker=kept") {
		t.Fatalf("no warning for a worker still in the fleet; logged %q", buf.String())
	}
}

// A dropped connection to a worker fails its output passes and its catalog
// watch alike, and the set keeps following once it is back; lost contact, back
// and gone are the tail's to say, so neither is warned about here.
func TestADroppedConnectionIsNotWarnedAsOutputTrouble(t *testing.T) {
	var buf bytes.Buffer
	c := &Cluster{ctx: t.Context(), log: slog.New(slog.NewTextHandler(&buf, nil)),
		workers: []*workerConn{{id: "kept"}}}
	dropped := fmt.Errorf("list the streams: %w", status.Error(codes.Unavailable, "error reading from server: EOF"))

	_ = c.onOutputError(dsclient.MirrorCandidate{Source: "kept"}, dropped)
	c.onDiscoveryDegraded("kept", fmt.Errorf("%w: %w", dsclient.ErrCatalogWatchUnavailable, dropped))
	if buf.Len() != 0 {
		t.Fatalf("warned about a dropped connection: %s", buf.String())
	}
	c.onDiscoveryDegraded("kept", fmt.Errorf("%w: %w", dsclient.ErrCatalogWatchUnavailable, status.Error(codes.Unimplemented, "no catalog")))
	if !strings.Contains(buf.String(), "falling back to polling") {
		t.Fatalf("no warning for a worker that cannot serve its catalog; logged %q", buf.String())
	}
}

// Scaling down must never drop a job. A worker is only retired while idle, and
// idle is decided under the same lock that assigns work.
func TestScaleDownNeverDropsWork(t *testing.T) {
	c := start(t, Config{
		Target:      InProcess(),
		Concurrency: 2,
		Scaling: Scaling{
			Min:           1,
			Max:           4,
			JobsPerWorker: 1,
			Interval:      20 * time.Millisecond,
			IdleTimeout:   30 * time.Millisecond, // aggressively retire
		},
	})

	// Several rounds, so scale-up and scale-down interleave with dispatch.
	for round := range 4 {
		in := make([]int, 25)
		want := make([]int, 25)
		for i := range in {
			in[i] = round*100 + i
			want[i] = in[i] * 2
		}
		got, err := mapOn(t.Context(), c, double, in)
		if err != nil {
			t.Fatalf("round %d: Map: %v", round, err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("round %d: results wrong while scaling:\n got %v\nwant %v", round, got, want)
		}
	}
}

// The local-process target must scale the same way, since the policy is
// supposed to be independent of what a worker actually is.
func TestAutoscaleWorksOnTheLocalTarget(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}

	c := start(t, Config{
		Target:      LocalProcess(),
		Concurrency: 1,
		Scaling: Scaling{
			Min:           1,
			Max:           3,
			JobsPerWorker: 2,
			Interval:      100 * time.Millisecond,
			IdleTimeout:   time.Hour,
		},
	})

	in := make([]time.Duration, 12)
	for i := range in {
		in[i] = 500 * time.Millisecond
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := mapOn(t.Context(), c, slow, in); err != nil {
			t.Errorf("Map: %v", err)
		}
	}()

	if !eventually(t, 40*time.Second, func() bool { return c.Workers() > 1 }) {
		t.Errorf("the local target never scaled up; still %d worker(s)", c.Workers())
	}

	select {
	case <-done:
	case <-time.After(90 * time.Second):
		t.Fatal("Map never finished")
	}
}

func eventually(t *testing.T, limit time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		select {
		case <-time.After(25 * time.Millisecond):
		case <-t.Context().Done():
			return false
		}
	}
	return cond()
}

// THE POINT: a new worker is only worth what the live slots will not have
// started by the time it is up. Slots are played forward by each function's
// run time; one whose job has no known run time stays busy.
func TestUnservedIsWhatTheLiveSlotsLeaveForANewWorker(t *testing.T) {
	now := time.Now()
	w := &workerConn{id: "w"}
	running := func(fn string, for_ time.Duration) *pendingJob {
		return &pendingJob{job: jobEnvelope{Func: fn}, worker: w, started: now.Add(-for_), done: make(chan struct{})}
	}
	queued := func(fn string, n int) []*pendingJob {
		var out []*pendingJob
		for i := range n {
			out = append(out, &pendingJob{job: jobEnvelope{Func: fn}, worker: w, since: now.Add(time.Duration(i)), done: make(chan struct{})})
		}
		return out
	}
	cases := []struct {
		name string
		boot time.Duration
		jobs []*pendingJob
		want int
	}{
		{"no boot timed yet", 0, append(queued("a", 3), running("a", 0)), 3},
		{"slots free before the boot take one job each", 80 * time.Second,
			append(queued("a", 4), running("a", 30*time.Second), running("a", 30*time.Second)), 2},
		{"short jobs all start before the boot", 80 * time.Second, queued("b", 10), 0},
		{"an unknown run time keeps its slot", 80 * time.Second,
			append(queued("a", 4), running("x", 0), running("x", 0)), 4},
		{"a free slot takes one job of unknown run time", 80 * time.Second,
			append(queued("x", 3), running("a", 75*time.Second)), 1},
		{"started jobs beyond the slots wait for one", 80 * time.Second,
			[]*pendingJob{running("x", 3), running("x", 2), running("x", 1), running("x", 0)}, 2},
		{"started jobs beyond the slots, no boot timed yet", 0,
			[]*pendingJob{running("a", 3), running("a", 2), running("a", 1)}, 1},
	}
	for _, tc := range cases {
		c := &Cluster{
			cfg:      Config{Concurrency: 2},
			workers:  []*workerConn{w},
			pending:  map[string]*pendingJob{},
			bootTime: tc.boot,
			runTime:  map[string]time.Duration{"a": 60 * time.Second, "b": 10 * time.Second},
		}
		for i, p := range tc.jobs {
			c.pending[strconv.Itoa(i)] = p
		}
		if got := c.unservedLocked(now); got != tc.want {
			t.Errorf("%s: unserved = %d, want %d", tc.name, got, tc.want)
		}
	}
}

// THE POINT: unset, the idle timeout is what a replacement costs to boot, so a
// worker is kept idle no longer than booting another would take.
func TestIdleTimeoutDefaultsToTheBootTime(t *testing.T) {
	cases := []struct {
		set, boot, want time.Duration
	}{
		{0, 0, defaultIdleTimeout},
		{0, 90 * time.Second, 90 * time.Second},
		{0, time.Second, minIdleTimeout},
		{15 * time.Minute, 90 * time.Second, 15 * time.Minute},
	}
	for _, tc := range cases {
		c := &Cluster{cfg: Config{Scaling: Scaling{IdleTimeout: tc.set}}, bootTime: tc.boot}
		if got := c.idleTimeoutLocked(); got != tc.want {
			t.Errorf("IdleTimeout %s, boot %s: idle timeout %s, want %s", tc.set, tc.boot, got, tc.want)
		}
	}
}

// THE POINT: a backlog the live workers clear before a new one could boot does
// not scale the fleet up; the new worker would arrive to nothing.
func TestShortBacklogDoesNotOutlastABoot(t *testing.T) {
	c := start(t, Config{
		Target:      InProcess(),
		Concurrency: 1,
		Scaling: Scaling{
			Min:           1,
			Max:           4,
			JobsPerWorker: 1,
			Interval:      20 * time.Millisecond,
			IdleTimeout:   time.Hour,
		},
	})
	if _, err := mapOn(t.Context(), c, slow, []time.Duration{20 * time.Millisecond}); err != nil {
		t.Fatalf("Map: %v", err)
	}
	c.mu.Lock()
	c.bootTime = time.Minute
	c.mu.Unlock()

	in := make([]time.Duration, 8)
	for i := range in {
		in[i] = 20 * time.Millisecond
	}
	if _, err := mapOn(t.Context(), c, slow, in); err != nil {
		t.Fatalf("Map: %v", err)
	}
	// A scale-up decided during the burst lands a little later.
	if eventually(t, 2*time.Second, func() bool { return c.Workers() > 1 }) {
		t.Fatalf("scaled to %d workers for a backlog one worker clears in well under a boot", c.Workers())
	}
}

// THE POINT: the floor is kept with no work at all: a lost worker is replaced
// even though no queued job would go to its replacement.
func TestALostWorkerIsReplacedWithNothingQueued(t *testing.T) {
	c := start(t, Config{
		Target:  InProcess(),
		Scaling: Scaling{Min: 2, Max: 2, Interval: 50 * time.Millisecond},
	})
	if _, err := mapOn(t.Context(), c, slow, []time.Duration{time.Millisecond}); err != nil {
		t.Fatalf("Map: %v", err)
	}
	c.mu.Lock()
	victim := c.workers[0]
	c.mu.Unlock()
	victim.dead.Store(true)

	if !eventually(t, 20*time.Second, func() bool {
		c.mu.Lock()
		gone := !slices.Contains(c.workers, victim)
		c.mu.Unlock()
		return gone && c.Workers() == 2
	}) {
		t.Fatalf("the floor of 2 was not restored; %d live", c.Workers())
	}
}

// wakeAndWork waits for a value, then holds its slot a while, and says which
// worker it finished on.
var wakeAndWork = flow.Define(func(ctx flow.Context, in feed) (string, error) {
	if _, _, err := in.Values.Recv(ctx); err != nil {
		return "", err
	}
	time.Sleep(1500 * time.Millisecond)
	return jobFrom(ctx).node.id, nil
}, flow.WithName("test.wakeAndWork"))

// THE POINT: threads packed onto a worker while they waited, which wake together,
// do not queue there for its slots while another worker has one free: the worker
// hands the extra back, and they finish elsewhere. Seen for real: ten threads on
// an eight-slot worker, two of them ready and stuck, beside an idle worker.
func TestWokenThreadsWithNoSlotMoveToAFreeWorker(t *testing.T) {
	c := start(t, Config{Target: InProcess(), Workers: 1, Concurrency: 1})
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	grown := make(chan struct{})
	go func() {
		defer close(grown)
		time.Sleep(time.Second)
		workers, err := c.launch(ctx, 1)
		if err != nil {
			t.Errorf("launch: %v", err)
			return
		}
		for _, w := range workers {
			c.adopt(w)
		}
	}()

	var ran []string
	err := c.Run(ctx, flow.NewName(), func(ctx flow.Context) error {
		r1, w1 := ctx.NewChannel[int]()
		r2, w2 := ctx.NewChannel[int]()
		a := ctx.Go(wakeAndWork, feed{Values: r1})
		if err := ctx.Sleep(300 * time.Millisecond); err != nil {
			return err
		}
		b := ctx.Go(wakeAndWork, feed{Values: r2})
		<-grown
		for _, w := range []flow.Writer[int]{w1, w2} {
			if err := w.Send(ctx, 1); err != nil {
				return err
			}
		}
		for _, f := range []*flow.Future[string]{a, b} {
			on, err := f.Await(ctx)
			if err != nil {
				return err
			}
			ran = append(ran, on)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if ran[0] == ran[1] {
		t.Fatalf("both woken threads finished on %s, one queueing for its only slot while another worker sat free", ran[0])
	}
}

// THE POINT: with each worker sizing itself, a scale-up decided before any had
// said its size took every worker to carry one job, so the first burst asked for
// the Max. Seen for real: 72 jobs on 4-slot workers launched 20, not 18.
func TestAScaleUpWaitsToLearnAWorkersSize(t *testing.T) {
	now := time.Now()
	fresh := &workerConn{id: "fresh", joined: now.Add(-time.Second)}
	old := &workerConn{id: "old", joined: now.Add(-time.Minute)}
	sized := &workerConn{id: "sized", joined: now.Add(-time.Second), stats: &workerStats{Slots: 4}}
	cases := []struct {
		name    string
		vary    bool
		workers []*workerConn
		want    int
	}{
		{"slots set in the config", false, []*workerConn{fresh}, math.MaxInt},
		{"a worker said its size", true, []*workerConn{fresh, sized}, math.MaxInt},
		{"one just joined, about to say", true, []*workerConn{fresh}, 0},
		{"none said for long", true, []*workerConn{old}, 1},
		{"no worker yet", true, nil, 1},
	}
	for _, tc := range cases {
		c := &Cluster{workers: tc.workers, slotsPerWorkerVary: tc.vary}
		if got := c.unsizedCapLocked(now); got != tc.want {
			t.Errorf("%s: cap %d, want %d", tc.name, got, tc.want)
		}
	}
}
