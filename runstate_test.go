package wings

import (
	"context"
	"testing"
	"time"
)

// THE POINT: a run a coordinator was carrying when it died is recorded as
// unfinished, so the next coordinator over the cluster resumes it unasked —
// it need not be told which workflow to run — and, once it ends, forgets it.
// Whether the predecessor died as the run forked a thread, before the fork was
// on record, or once the thread ran, the thread is carried on, not failed.
func TestARestartedCoordinatorResumesTheRunsLeftUnfinished(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ready func(p *pendingJob) bool
	}{
		{"just forked", func(*pendingJob) bool { return true }},
		{"thread running", func(p *pendingJob) bool { return !p.started.IsZero() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := Config{Target: InProcess(), Workers: 1, Dir: dir}
			rejoined.Store(new(""))

			first, err := Start(t.Context(), cfg)
			if err != nil {
				t.Fatalf("Start: %v", err)
			}
			firstDone := make(chan error, 1)
			go func() { firstDone <- first.RunWorkflow(t.Context(), spawnsASlowChild, 2*time.Second) }()
			if !eventually(t, 10*time.Second, func() bool {
				first.mu.Lock()
				defer first.mu.Unlock()
				for _, p := range first.pending {
					if tc.ready(p) {
						return true
					}
				}
				return false
			}) {
				t.Fatal("the run's thread never got that far")
			}
			abandon(t, first)
			<-firstDone

			second, err := Start(t.Context(), cfg)
			if err != nil {
				t.Fatalf("restart: %v", err)
			}
			defer func() {
				if err := second.Stop(context.Background()); err != nil {
					t.Errorf("Stop: %v", err)
				}
			}()
			resumed, err := second.resumeRuns(t.Context(), "")
			if err != nil {
				t.Fatalf("ResumeRuns: %v", err)
			}
			if resumed != 1 || *rejoined.Load() != "finished" {
				t.Fatalf("resumed %d runs, the thread gave %q; want the one run carried to its end", resumed, *rejoined.Load())
			}
			second.openRuns.flush()
			left, err := second.openRuns.latest(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if len(left) != 0 {
				t.Fatalf("runs still recorded as unfinished after they ended: %v", left)
			}
		})
	}
}

// THE POINT: a run interrupted by its caller is not over; one that returns, even
// with an error, is.
func TestOnlyAnInterruptedRunStaysUnfinished(t *testing.T) {
	c := start(t, Config{Workers: 1})
	ctx, cancel := context.WithCancel(t.Context())
	c.beginRun(ctx, "failed", "")(context.DeadlineExceeded)
	c.beginRun(ctx, "kept", "")(nil)
	cancel()
	c.beginRun(ctx, "interrupted", "")(context.Canceled)
	c.openRuns.flush()
	left, err := c.openRuns.latest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 1 || left[0].Name != "interrupted" {
		t.Fatalf("unfinished runs %v, want only the interrupted one", left)
	}
}

// THE POINT: the store's state is the newest record of each key not removed,
// and a key removed and written again is back.
func TestAStateStoreKeepsTheNewestRecordOfEachKey(t *testing.T) {
	c := start(t, Config{Workers: 1})
	s := c.openRuns
	s.put(runRecord{Name: "a", Workflow: "one"})
	s.put(runRecord{Name: "b"})
	s.put(runRecord{Name: "a", Workflow: "two"})
	s.remove("b")
	s.put(runRecord{Name: "c"})
	s.remove("c")
	s.put(runRecord{Name: "c", Workflow: "again"})
	s.flush()
	got, err := s.latest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	want := []runRecord{{Name: "a", Workflow: "two"}, {Name: "c", Workflow: "again"}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("state %v, want %v", got, want)
	}
}
