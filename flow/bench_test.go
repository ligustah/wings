package flow_test

import (
	"context"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

var setUpOnce time.Duration

var benchSleep = flow.DefineBenchmark(func(ctx flow.Context, b *flow.B) error {
	time.Sleep(setUpOnce)
	for b.Loop() {
		time.Sleep(10 * time.Millisecond)
	}
	return nil
}, flow.WithName("test.bench.sleep"), flow.StandsFor(slow))

// THE POINT: a benchmark loops for the time asked, its setup untimed, and
// reports what one operation took; it is listed with what it stands for.
func TestABenchmarkTimesItsLoopOnly(t *testing.T) {
	setUpOnce = 200 * time.Millisecond
	got, err := flow.RunBenchmark(flow.Bind(context.Background(), flow.Local()), benchSleep.Name(), 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if got.Ops < 3 || got.Elapsed < 100*time.Millisecond || got.Elapsed > 180*time.Millisecond {
		t.Errorf("sample %+v, want about 100ms of 10ms ops with the 200ms setup left out", got)
	}
	if p := got.PerOp(); p < 10*time.Millisecond || p > 30*time.Millisecond {
		t.Errorf("per op %s, want about 10ms", p)
	}

	var info *flow.BenchmarkInfo
	for _, b := range flow.Benchmarks() {
		if b.Name == "test.bench.sleep" {
			info = &b
		}
	}
	if info == nil || len(info.Stands) != 1 || info.Stands[0] != "flow.slow" {
		t.Errorf("listed as %+v, want it standing for flow.slow", info)
	}
}

// THE POINT: one operation is measured even when it outlasts the time asked.
func TestABenchmarkRunsAtLeastOnce(t *testing.T) {
	setUpOnce = 0
	got, err := flow.RunBenchmark(flow.Bind(context.Background(), flow.Local()), benchSleep.Name(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if got.Ops != 1 {
		t.Errorf("%d ops, want exactly one", got.Ops)
	}
}
