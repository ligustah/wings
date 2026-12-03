package wings

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

// THE POINT: the pull's progress watch reconnects a pull that is behind and
// applying nothing, then declares the worker lost if that does not clear it —
// but a pull that keeps advancing, however slowly, resets the clock and trips
// neither, so a slow or paging pull is never mistaken for a wedged one.
func TestPullWatchEscalatesOnlyWhenFrozenAndBehind(t *testing.T) {
	base := time.Now()
	at := func(d time.Duration) time.Time { return base.Add(d) }

	t.Run("caught up never trips", func(t *testing.T) {
		var pw pullWatch
		for s := time.Duration(0); s < 10*time.Minute; s += pullWatchInterval {
			if r, l := pw.observe(false, 100, 0, at(s)); r || l {
				t.Fatalf("caught up at %s escalated: reconnect=%v lost=%v", s, r, l)
			}
		}
	})

	t.Run("slow but advancing never trips", func(t *testing.T) {
		var pw pullWatch
		var applied int64
		for s := time.Duration(0); s < 10*time.Minute; s += pullWatchInterval {
			applied++ // behind the whole time, yet always applying more
			if r, l := pw.observe(true, applied, 0, at(s)); r || l {
				t.Fatalf("advancing pull at %s escalated: reconnect=%v lost=%v", s, r, l)
			}
		}
	})

	t.Run("a transaction still arriving never trips", func(t *testing.T) {
		var pw pullWatch
		var received int64
		for s := time.Duration(0); s < 10*time.Minute; s += pullWatchInterval {
			received += 1 << 20 // nothing applied: one transaction, larger than the graces allow for
			if r, l := pw.observe(true, 500, received, at(s)); r || l {
				t.Fatalf("pull still receiving at %s escalated: reconnect=%v lost=%v", s, r, l)
			}
		}
	})

	t.Run("frozen and behind reconnects once then faults", func(t *testing.T) {
		var pw pullWatch
		var reconnects int
		var firstReconnect, faultAt time.Duration = -1, -1
		for s := time.Duration(0); s <= pullFaultGrace+pullWatchInterval; s += pullWatchInterval {
			r, l := pw.observe(true, 500, 0, at(s)) // behind and frozen throughout
			if r {
				reconnects++
				if firstReconnect < 0 {
					firstReconnect = s
				}
			}
			if l {
				faultAt = s
				break
			}
		}
		// The first reading sets the baseline, so the stall is measured from the
		// second; each escalation then falls in the interval it is first observed.
		if reconnects != 1 {
			t.Fatalf("reconnected %d times, want exactly once", reconnects)
		}
		if firstReconnect < pullInterruptGrace || firstReconnect > pullInterruptGrace+2*pullWatchInterval {
			t.Fatalf("reconnected at %s, want near the interrupt grace %s", firstReconnect, pullInterruptGrace)
		}
		if faultAt < pullFaultGrace || faultAt > pullFaultGrace+2*pullWatchInterval {
			t.Fatalf("faulted at %s, want near the fault grace %s", faultAt, pullFaultGrace)
		}
	})

	t.Run("progress after a stall clears it", func(t *testing.T) {
		var pw pullWatch
		pw.observe(true, 500, 0, at(0))                  // baseline
		pw.observe(true, 500, 0, at(pullInterruptGrace)) // frozen, but not yet reconnecting off one baseline
		if r, l := pw.observe(true, 900, 0, at(pullInterruptGrace+pullWatchInterval)); r || l {
			t.Fatalf("progress did not clear the stall: reconnect=%v lost=%v", r, l)
		}
		// The clock is reset, so a fresh freeze must run the full grace again.
		if r, l := pw.observe(true, 900, 0, at(pullFaultGrace)); r || l {
			t.Fatalf("stall clock was not reset by progress: reconnect=%v lost=%v", r, l)
		}
	})
}

var commitsAndMarks = flow.Define(func(ctx flow.Context, marker string) (int, error) {
	return ctx.Effect(func() (int, error) { return 1, os.WriteFile(marker, nil, 0o644) })
}, flow.WithName("test.commitsAndMarks"))

// THE POINT: a pull frozen while the coordinator's own store is slow to answer
// is the coordinator's stall, so the worker is kept; with the store answering
// promptly, the same frozen pull costs the worker.
func TestAPullFrozenByTheCoordinatorsOwnStoreKeepsTheWorker(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	defer func(w, i, f, l time.Duration) {
		pullWatchInterval, pullInterruptGrace, pullFaultGrace, pullLocalStall = w, i, f, l
	}(pullWatchInterval, pullInterruptGrace, pullFaultGrace, pullLocalStall)
	pullWatchInterval, pullInterruptGrace, pullFaultGrace = 200*time.Millisecond, time.Second, 2*time.Second

	for _, tc := range []struct {
		name     string
		local    time.Duration
		wantLost bool
	}{
		{"store slow", 0, false},
		{"store prompt", time.Hour, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pullLocalStall = tc.local
			release := make(chan struct{})
			pullHold = func(ctx context.Context, _ string) error {
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			defer func() { pullHold = nil }()

			logs := &syncLog{}
			c := start(t, Config{
				Target: LocalProcess(), Workers: 1,
				Logger: slog.New(slog.NewTextHandler(logs, nil)),
			})
			marker := filepath.Join(t.TempDir(), "ran")
			done := make(chan error, 1)
			go func() {
				done <- c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
					_, err := ctx.Go(commitsAndMarks, marker).Await(ctx)
					return err
				})
			}()
			if !eventually(t, 60*time.Second, func() bool { _, err := os.Stat(marker); return err == nil }) {
				t.Fatal("the job never ran")
			}
			lost := func() bool { return strings.Contains(logs.String(), "pull of a worker is wedged") }
			if got := eventually(t, 3*pullFaultGrace, lost); got != tc.wantLost {
				t.Fatalf("worker declared lost = %v, want %v", got, tc.wantLost)
			}
			dumped := func() bool {
				dumps, _ := filepath.Glob(filepath.Join(c.dir, "stall-*.txt"))
				return len(dumps) > 0
			}
			if !eventually(t, 3*pullFaultGrace, dumped) {
				t.Fatal("the stall's goroutines were not kept")
			}
			close(release)
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("Run: %v", err)
				}
			case <-time.After(90 * time.Second):
				t.Fatal("the run never finished once the pull was let go")
			}
		})
	}
}

// THE POINT: what a job commits on a worker with an engine of its own comes
// home as the transactions it committed. The coordinator's engine knows each
// writer it has applied and how far — which no copy made a stream at a time
// could tell it — and the copy is readable as the same recording.
func TestWhatAJobCommitsComesHomeAsTransactions(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 1})
	ctx := c.Bind(t.Context())

	rec, err := simulate(ctx, 50)
	if err != nil {
		t.Fatalf("simulate: %v", err)
	}
	var got int
	for _, err := range Replay[Tick](ctx, rec) {
		if err != nil {
			t.Fatalf("Replay: %v", err)
		}
		got++
	}
	if got != 50 {
		t.Fatalf("replayed %d events, want 50", got)
	}

	// The attempt's transactional id, as the worker's engine named the
	// writer: the job's, from the journal, the main thread, and attempt 0.
	// Each thread commits under its own producer now, so the writer carries
	// the thread id between the job and the attempt.
	entries := awaitJournal(t, c, func(es []journalEntry) bool { return countKind(es, journalCompleted) >= 1 })
	var job string
	for _, e := range entries {
		if e.Kind == journalSubmitted {
			job = e.Job
		}
	}
	if job == "" {
		t.Fatalf("no submitted job in the journal: %+v", entries)
	}
	workload := "wings.job." + streamPart(job) + "." + streamPart(flow.MainThread) + "." + strconv.Itoa(0)
	deadline := time.Now().Add(5 * time.Second)
	for {
		mark, known, err := c.engine.Coordinator().AppliedThrough(workload)
		if err != nil {
			t.Fatalf("AppliedThrough: %v", err)
		}
		if known {
			if mark.Epoch != 1 || mark.Sequence == 0 {
				t.Fatalf("the mark for %s is %+v", workload, mark)
			}
			// Only the pull's own connection is metered: the transactions came
			// over it, not over the one the worker's other traffic shares.
			c.mu.Lock()
			w := c.workers[0]
			c.mu.Unlock()
			if w.pulled.received.Load() == 0 {
				t.Fatal("the pull's own connection carried nothing")
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the coordinator's engine has applied nothing from writer %s; the recording was copied some other way", workload)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// THE POINT: the puller takes every transaction a worker committed, a moved-away
// attempt's included, and declines only the coordinator's own streams pushed out
// to a reader.
func TestThePullerDeclinesOnlyPushes(t *testing.T) {
	c := &Cluster{pending: map[string]*pendingJob{}}
	c.pending["ep-1"] = &pendingJob{job: jobEnvelope{ID: "ep-1", Attempt: 2}}
	for _, tc := range []struct {
		workload string
		want     bool
	}{
		{"wings.job.ep-1.2", true},                // the attempt the job is on
		{"wings.job.ep-1.3", true},                // one the coordinator has yet to hear of
		{"wings.job.ep-1.1", true},                // an attempt the job moved on from
		{"wings.job.ep-1.0", true},                // ditto
		{"wings.job.ep-2.0", true},                // a settled job: its output may still be arriving home
		{"wings.lineage.some.stream", true},       // not an attempt's at all
		{"wings.job.odd", true},                   // not the shape expected; the engine's to judge
		{pushGroup("w-1", "run/main.ch5"), false}, // the coordinator's own stream, pushed to a reader
	} {
		if got := c.pullWanted(tc.workload); got != tc.want {
			t.Errorf("pullWanted(%q) = %v, want %v", tc.workload, got, tc.want)
		}
	}
}
