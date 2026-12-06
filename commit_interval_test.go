package wings

import (
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

// THE POINT: under a CommitInterval the coordinator coalesces its commits —
// history and channel sends alike — yet a thread flushes what it has written as
// it parks (here on the await), so the worker still gets every value and the run
// returns the right total. Were the flush-at-park missing, the coalesced sends
// would never reach the worker and the run would hang.
func TestACommitIntervalHoldsHistoryButFlushesAtParks(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	const interval = 10 * time.Second
	const n = 5
	c := start(t, Config{Target: LocalProcess(), Workers: 1, Concurrency: 1, CommitInterval: interval})

	var got int
	started := time.Now()
	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		r, w := ctx.NewChannel[int]()
		consumer := ctx.Go(sums, feed{Values: r})
		for i := 1; i <= n; i++ {
			// A plain history event between sends: its commit coalesces under the
			// interval, to be flushed when the thread next parks.
			if _, err := ctx.Effect(func() (int, error) { return i, nil }); err != nil {
				return err
			}
			if err := w.Send(ctx, i); err != nil {
				return err
			}
		}
		if err := w.Close(ctx); err != nil {
			return err
		}
		var err error
		got, err = consumer.Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got != 15 {
		t.Fatalf("the consumer summed %d, want 15", got)
	}
	// Were the values only flushed once the transaction aged past CommitInterval,
	// the run would take about one interval; the await's flush-at-park delivers them
	// at once, so it finishes well under that.
	if took := time.Since(started); took > interval/2 {
		t.Fatalf("the run took %v with a %v commit interval; the flush-at-park did not deliver the sends", took, interval)
	}
}

// THE POINT: a CommitInterval coalesces commits, yet a bounded channel keeps
// flowing. The coordinator sends past the capacity; each side flushes what it has
// coalesced as it parks — the sender on a full buffer, the reader when it runs out
// — so a value reaches the reader and a consume report frees the sender's place
// without waiting out the interval. Were the boundary flush missing, the run
// would either deadlock or crawl at one interval per exchange.
func TestACommitIntervalDoesNotStallABoundedChannel(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	const interval = 10 * time.Second
	const n = 20
	c := start(t, Config{Target: LocalProcess(), Workers: 1, Concurrency: 1, CommitInterval: interval})

	var got int
	started := time.Now()
	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		r, w := ctx.NewChannel[int](flow.WithCapacity(1))
		consumer := ctx.Go(sums, feed{Values: r})
		for i := 1; i <= n; i++ {
			if err := w.Send(ctx, i); err != nil {
				return err
			}
		}
		if err := w.Close(ctx); err != nil {
			return err
		}
		var err error
		got, err = consumer.Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if want := n * (n + 1) / 2; got != want {
		t.Fatalf("the consumer summed %d, want %d", got, want)
	}
	if took := time.Since(started); took > interval/2 {
		t.Fatalf("the run took %v with a %v commit interval; the flush-at-park did not keep the channel flowing", took, interval)
	}
}

// THE POINT: under a CommitInterval a thread's transaction is held open to
// coalesce; a long step that records no event would let the backend's timeout reap
// it. [flow.Context.Blocking] runs that step off-thread while the thread commits on
// a timer (the coordinator installs no Progress, so its keep-alive is a plain
// commit, not a heartbeat), so the transaction stays young and the next event still
// appends. Before Blocking, the event after such a step failed with "cannot append
// to a transaction that is being finalized" and killed the run.
func TestACommitIntervalSurvivesALongBlockingStep(t *testing.T) {
	// A small per-transaction budget so the backend's reaper (which sweeps every few
	// seconds) would time the held transaction out during the step rather than after
	// its multi-minute default. The step outlasts several sweeps.
	defer func(b time.Duration) { coordTxBudget = b }(coordTxBudget)
	coordTxBudget = 500 * time.Millisecond

	c := start(t, Config{Target: InProcess(), CommitInterval: 100 * time.Millisecond})
	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		// An event opens the transaction; the interval holds it open.
		if _, err := ctx.Effect(func() (int, error) { return 1, nil }); err != nil {
			return err
		}
		// A step that records nothing for far longer than the budget: Blocking commits
		// on its beat so the transaction is never reaped.
		if _, err := ctx.Blocking(func() (int, error) {
			time.Sleep(8 * time.Second)
			return 2, nil
		}); err != nil {
			return err
		}
		// The event after the long step must find a live transaction to append to.
		if _, err := ctx.Effect(func() (int, error) { return 3, nil }); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// THE POINT: an Effect that outlasts the transaction budget does not lose the
// events its thread wrote just before it. Nothing else commits them while it
// runs, so without a commit of its own the next append fails the run.
func TestACommitIntervalSurvivesALongEffect(t *testing.T) {
	defer func(b time.Duration) { coordTxBudget = b }(coordTxBudget)
	coordTxBudget = 500 * time.Millisecond

	c := start(t, Config{Target: InProcess(), CommitInterval: 100 * time.Millisecond})
	calls := 0
	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		calls++
		if _, err := ctx.Effect(func() (int, error) { return 1, nil }); err != nil {
			return err
		}
		_, err := ctx.Effect(func() (int, error) {
			time.Sleep(8 * time.Second)
			return 2, nil
		})
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if calls != 1 {
		t.Fatalf("the run took %d attempts, want 1", calls)
	}
}

// THE POINT: quick effects still coalesce; a clock read must not cost an fsync.
func TestQuickEffectsCoalesceTheirCommits(t *testing.T) {
	const n = 200
	c := start(t, Config{Target: InProcess(), CommitInterval: time.Minute, UI: "127.0.0.1:0"})
	before := c.streamMetrics.txCommit.Load()
	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		for i := range n {
			if _, err := ctx.Effect(func() (int, error) { return i, nil }); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := c.streamMetrics.txCommit.Load() - before; got > n/10 {
		t.Fatalf("%d quick effects took %d commits; want them coalesced", n, got)
	}
}

// THE POINT: the beat is also a worker's heartbeat, so it stays short however
// long a transaction may stay open.
func TestTheBlockingBeatStaysShort(t *testing.T) {
	for _, interval := range []time.Duration{0, time.Hour} {
		if got := blockingBeat(0, interval); got > time.Minute {
			t.Errorf("with a commit interval of %s the beat is %s; want at most a minute", interval, got)
		}
	}
}

var panicsMidTransaction = flow.Define(func(ctx flow.Context, _ int) (int, error) {
	if _, err := ctx.Effect(func() (int, error) { return 1, nil }); err != nil {
		return 0, err
	}
	panic("deliberate panic mid-transaction")
}, flow.WithName("test.panicsMidTransaction"))

// THE POINT: a panicking attempt leaves no transaction open; one left to time
// out hides what a retry writes to the same channels.
func TestAPanicLeavesNoTransactionOpen(t *testing.T) {
	c := start(t, Config{Target: InProcess(), Workers: 1, CommitInterval: time.Hour, UI: "127.0.0.1:0"})
	if _, err := panicsMidTransaction(c.Bind(t.Context()), 0); err == nil {
		t.Fatal("the panic was not reported")
	}
	m := c.streamMetrics
	begun, ended := m.txBegin.Load(), m.txCommit.Load()+m.txAbort.Load()
	if begun == 0 || begun != ended {
		t.Fatalf("%d transactions begun, %d ended; want all ended", begun, ended)
	}
}

// THE POINT: the CommitInterval reaches the WORKERS, the fsync path that matters
// most — a worker runs the bulk of the jobs. A forked producer on a worker sends
// under a long interval, so its channel sends coalesce into far fewer commits
// rather than one fsync each; yet the values still reach the coordinator's reader,
// flushed as the producer's thread ends (and by its heartbeats), so the reader
// sums them all well within the interval. Were the worker sink to ignore the
// interval it would fsync per send; were it to coalesce without flushing at the
// boundaries, the values would never arrive.
func TestACommitIntervalCoalescesAWorkersSendsYetDelivers(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	const interval = 10 * time.Second
	const n = 50
	c := start(t, Config{Target: LocalProcess(), Workers: 1, Concurrency: 1, CommitInterval: interval})

	var got int
	started := time.Now()
	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		r, w := ctx.NewChannel[int]()
		producer := ctx.Go(counts, writeFeed{Values: w, Count: n})
		for {
			v, ok, err := r.Recv(ctx)
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			got += v
		}
		_, err := producer.Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if want := n * (n + 1) / 2; got != want {
		t.Fatalf("the reader summed %d, want %d", got, want)
	}
	if took := time.Since(started); took > interval/2 {
		t.Fatalf("the run took %v with a %v commit interval; the worker's boundary flush did not deliver its sends", took, interval)
	}
}
