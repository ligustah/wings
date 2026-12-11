package wings

import (
	"context"
	"testing"
	"time"
)

// THE POINT: a coordinator inheriting the cluster's settings takes each one it
// leaves zero and did not ask for by name, keeps every one it set, and takes the
// fleet's size — a count or a scaling policy — whole or not at all.
func TestInheritingTakesOnlyTheSettingsLeftUnsaid(t *testing.T) {
	recorded := settings{
		Key: settingsKey, Workers: 0, Scaling: Scaling{Min: 1, Max: 6, IdleTimeout: time.Minute},
		Concurrency: 4, MaxAttempts: 7, PreemptAfter: time.Second, RetainHistory: true, FillCPU: true,
	}

	var all Config
	all.inherit(recorded, nil)
	if all.Scaling != recorded.Scaling || all.Concurrency != 4 || all.MaxAttempts != 7 ||
		all.PreemptAfter != time.Second || !all.RetainHistory || !all.FillCPU {
		t.Fatalf("nothing said, got %+v; want every recorded setting", settingsOf(all))
	}

	kept := Config{Concurrency: 2}
	kept.inherit(recorded, map[string]bool{"preempt-after": true, "keep-history": true, "fill-cpu": true})
	if kept.Concurrency != 2 || kept.PreemptAfter != 0 || kept.RetainHistory || kept.FillCPU || kept.MaxAttempts != 7 {
		t.Fatalf("got %+v; want concurrency 2 and preemption, history and filling off as asked, attempts inherited", settingsOf(kept))
	}

	fixed := Config{Workers: 3}
	fixed.inherit(recorded, nil)
	if fixed.Scaling != (Scaling{}) || fixed.Workers != 3 {
		t.Fatalf("got %+v; want the 3 workers asked for, not the recorded scaling", settingsOf(fixed))
	}
	scaled := Config{}
	scaled.inherit(recorded, map[string]bool{"max-workers": true})
	if scaled.Scaling != (Scaling{}) {
		t.Fatalf("got %+v; want the policy asked for, not part of the recorded one", settingsOf(scaled))
	}

	byCores := settings{Key: settingsKey, CoresPerJob: 1}
	byCPUs := Config{CPUsPerJob: 2}
	byCPUs.inherit(byCores, nil)
	if byCPUs.CoresPerJob != 0 || byCPUs.CPUsPerJob != 2 {
		t.Fatalf("got %+v; want the CPUs a job asked for, not the recorded cores, which would outrank them", settingsOf(byCPUs))
	}
	var unsaid Config
	unsaid.inherit(byCores, nil)
	if unsaid.CoresPerJob != 1 {
		t.Fatalf("got %+v; want the recorded cores a job", settingsOf(unsaid))
	}
}

// THE POINT: what a coordinator ran with is recorded in the cluster, so the next
// one over the same Dir, told to inherit, runs with it unasked.
func TestTheNextCoordinatorRunsWithTheRecordedSettings(t *testing.T) {
	dir := t.TempDir()
	first, err := Start(t.Context(), Config{Dir: dir, Concurrency: 3, MaxAttempts: 7, CommitInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := first.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	second, err := Start(t.Context(), Config{Dir: dir, Inherit: true, MaxAttempts: 2})
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	got := second.cfg
	if err := second.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got.Concurrency != 3 || got.CommitInterval != 5*time.Millisecond || got.MaxAttempts != 2 {
		t.Fatalf("ran with concurrency %d, commit interval %s, attempts %d; want 3, 5ms and the 2 asked for",
			got.Concurrency, got.CommitInterval, got.MaxAttempts)
	}

	third, err := Start(t.Context(), Config{Dir: dir})
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer third.Stop(context.Background())
	if third.cfg.Concurrency != 0 {
		t.Fatalf("not told to inherit, ran with concurrency %d", third.cfg.Concurrency)
	}
}
