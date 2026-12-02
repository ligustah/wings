package wings

import (
	"sync"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

// THE POINT: the rate behind an ETA comes from the attempt's recent reports, so
// it follows a job that changes speed, and starts over when a retry resumes from
// an earlier point rather than reading the step back as negative progress.
func TestAPaceFollowsTheRecentReportsOfOneAttempt(t *testing.T) {
	t0 := time.Unix(1_000_000, 0)
	var p pace
	if p.rate() != 0 {
		t.Fatal("a rate before any report")
	}
	p.note(0, 0, t0)
	p.note(0, 10, t0.Add(10*time.Second))
	if got := p.rate(); got != 1 {
		t.Fatalf("rate %v, want 1/s", got)
	}
	if got, want := p.eta(flow.Report{Done: 10, Total: 100}), t0.Add(100*time.Second); !got.Equal(want) {
		t.Fatalf("eta %v, want %v", got, want)
	}
	if !p.eta(flow.Report{Done: 10}).IsZero() || !p.eta(flow.Report{Done: 100, Total: 100}).IsZero() {
		t.Fatal("an ETA without a total, or for finished work")
	}

	// Ten times faster for longer than the window: only the new speed counts.
	at, done := t0.Add(10*time.Second), int64(10)
	for range 30 {
		at, done = at.Add(10*time.Second), done+100
		p.note(0, done, at)
	}
	if got := p.rate(); got != 10 {
		t.Fatalf("rate %v after speeding up, want 10/s", got)
	}
	if len(p.samples) > paceSamples {
		t.Fatalf("%d samples kept, want at most %d", len(p.samples), paceSamples)
	}

	p.note(0, 5, at.Add(time.Second))
	if p.rate() != 0 || len(p.samples) != 1 {
		t.Fatalf("a report that went back kept %d samples", len(p.samples))
	}
	p.note(1, 6, at.Add(2*time.Second))
	if len(p.samples) != 1 {
		t.Fatalf("a new attempt kept %d samples of the last", len(p.samples))
	}
}

// THE POINT: a call may report on every item; what leaves the worker is at
// most one report per interval, and always the latest one in the end.
func TestReportsLeaveAtMostOncePerIntervalAndTheLatestLast(t *testing.T) {
	var (
		mu   sync.Mutex
		sent []int64
	)
	p := newReportPump(0, func(r flow.Report) {
		mu.Lock()
		sent = append(sent, r.Done)
		mu.Unlock()
	})
	p.every = 50 * time.Millisecond
	start := time.Now()
	for i := range int64(2000) {
		p.set(flow.Report{Done: i + 1, Total: 2000})
		if i%100 == 0 {
			time.Sleep(10 * time.Millisecond)
		}
	}
	took := time.Since(start)
	last := func() int64 {
		mu.Lock()
		defer mu.Unlock()
		if len(sent) == 0 {
			return 0
		}
		return sent[len(sent)-1]
	}
	if !eventually(t, 2*time.Second, func() bool { return last() == 2000 }) {
		t.Fatalf("the last report sent was %d, want 2000", last())
	}
	mu.Lock()
	n := len(sent)
	mu.Unlock()
	if limit := int(took/p.every) + 2; n > limit {
		t.Fatalf("%d reports sent in %s, want at most %d", n, took, limit)
	}

	p.stop()
	p.set(flow.Report{Done: 1})
	time.Sleep(3 * p.every)
	if got := last(); got != 2000 {
		t.Fatalf("a report was sent after the attempt ended: %d", got)
	}
}

// THE POINT: reports of a call under a heartbeat bound leave often enough to
// keep it alive.
func TestAReportPumpBeatsWithinTheHeartbeatBound(t *testing.T) {
	if got := newReportPump(200*time.Millisecond, nil).every; got != 50*time.Millisecond {
		t.Fatalf("paced at %s under a 200ms heartbeat bound, want 50ms", got)
	}
	if got := newReportPump(0, nil).every; got != reportEvery {
		t.Fatalf("paced at %s with no bound, want %s", got, reportEvery)
	}
}

var reportGate struct{ release chan struct{} }

// reporting works through total items, reporting each, and holds at the halfway
// mark until released. It never heartbeats.
var reporting = flow.Define(func(ctx flow.Context, total int64) (int64, error) {
	for i := range total {
		if i == total/2 {
			select {
			case <-reportGate.release:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		if err := ctx.Report(flow.Report{Done: i + 1, Total: total, Note: "items"}); err != nil {
			return 0, err
		}
		time.Sleep(5 * time.Millisecond)
	}
	return total, nil
}, flow.WithName("test.reports"), flow.WithHeartbeatTimeout(5*time.Second))

// THE POINT: a long call that reports how far it is shows that, and when it
// will finish, to whoever watches the cluster.
func TestAReportingCallShowsHowFarItIsAndWhenItWillFinish(t *testing.T) {
	reportGate.release = make(chan struct{})
	released := sync.OnceFunc(func() { close(reportGate.release) })
	t.Cleanup(released)

	c := start(t, Config{Target: InProcess(), Workers: 1, UI: "127.0.0.1:0"})
	type answer struct {
		n   int64
		err error
	}
	done := make(chan answer, 1)
	go func() {
		n, err := reporting(c.Bind(t.Context()), 200)
		done <- answer{n, err}
	}()

	var seen *reportView
	if !eventually(t, 20*time.Second, func() bool {
		var pending []pendingView
		getJSON(t, "http://"+c.uiAddr+"/api/pending", &pending)
		for _, p := range pending {
			if p.Func == "test.reports" && p.Report != nil && p.Report.Done >= 50 && !p.Report.ETA.IsZero() {
				seen = p.Report
				return true
			}
		}
		return false
	}) {
		t.Fatal("the dashboard never showed the call's progress with an ETA")
	}
	if seen.Total != 200 || seen.Note != "items" || seen.Rate <= 0 {
		t.Fatalf("shown %+v, want 200 items at a positive rate", *seen)
	}

	time.Sleep(500 * time.Millisecond)
	released()
	select {
	case a := <-done:
		if a.err != nil || a.n != 200 {
			t.Fatalf("got %d, %v; want 200", a.n, a.err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the call never finished")
	}
}

// onlyReports runs well past its heartbeat bound, reporting all the way and
// never heartbeating.
var onlyReports = flow.Define(func(ctx flow.Context, total int64) (int64, error) {
	for i := range total {
		if err := ctx.Report(flow.Report{Done: i + 1, Total: total}); err != nil {
			return 0, err
		}
		time.Sleep(10 * time.Millisecond)
	}
	return total, nil
}, flow.WithName("test.onlyReports"), flow.WithHeartbeatTimeout(300*time.Millisecond))

// THE POINT: a call that reports its progress is plainly not stuck, so its
// reports keep it alive under a heartbeat bound without it checkpointing.
func TestReportsAreHeartbeats(t *testing.T) {
	c := start(t, Config{Target: InProcess(), Workers: 2})
	n, err := onlyReports(c.Bind(t.Context()), 150)
	if err != nil || n != 150 {
		t.Fatalf("got %d, %v; want 150", n, err)
	}
	entries := awaitJournal(t, c, func(es []journalEntry) bool { return countKind(es, journalCompleted) >= 1 })
	if n := countKind(entries, journalRedispatch); n != 0 {
		t.Fatalf("the call was moved %d times while it reported", n)
	}
}
