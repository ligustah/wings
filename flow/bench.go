package flow

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"
)

// B is a benchmark's loop; see [DefineBenchmark].
type B struct {
	until   time.Time
	start   time.Time
	ops     int
	elapsed time.Duration
	d       time.Duration
}

// Loop reports whether the benchmark should run its operation once more. The
// first call starts the clock, so setup before the loop is not timed; it keeps
// the loop going for the time the run asked for, and at least once.
//
//	for b.Loop() { work() }
func (b *B) Loop() bool {
	now := time.Now()
	if b.start.IsZero() {
		b.start, b.until = now, now.Add(b.d)
		return true
	}
	b.ops++
	b.elapsed = now.Sub(b.start)
	return now.Before(b.until)
}

// BenchSample is what one run of a benchmark measured: how many operations it
// ran, and in how long.
type BenchSample struct {
	Ops     int
	Elapsed time.Duration
}

// PerOp is the time one operation took, zero when none ran.
func (s BenchSample) PerOp() time.Duration {
	if s.Ops == 0 {
		return 0
	}
	return s.Elapsed / time.Duration(s.Ops)
}

// Benchmark is a handle to a benchmark made by [DefineBenchmark].
type Benchmark struct{ b *benchmark }

type benchmark struct {
	run    Func[time.Duration, BenchSample]
	def    *def[time.Duration, BenchSample]
	stands []func() string
}

// Name is what the benchmark is defined under.
func (b Benchmark) Name() string { return b.b.def.Name() }

// DefineBenchmark registers a benchmark: an operation measured on each kind of
// machine, so a cluster can tell which kind does the work cheapest. Name the
// functions it stands for with [StandsFor]. Call it in a package-scope var, like
// [Define].
//
//	var BenchPlay = flow.DefineBenchmark(func(ctx flow.Context, b *flow.B) error {
//		board := fixedBoard()
//		for b.Loop() {
//			if _, err := play(board); err != nil {
//				return err
//			}
//		}
//		return nil
//	}, flow.WithName("play"), flow.StandsFor(Play))
func DefineBenchmark(fn func(Context, *B) error, opts ...Option) Benchmark {
	if fn == nil {
		panic("flow: DefineBenchmark requires a non-nil function")
	}
	var cfg definition
	for _, opt := range opts {
		opt(&cfg)
	}
	run, d := defineAt(func(ctx Context, dur time.Duration) (BenchSample, error) {
		b := &B{d: dur}
		if err := fn(ctx, b); err != nil {
			return BenchSample{}, err
		}
		return BenchSample{Ops: b.ops, Elapsed: b.elapsed}, nil
	}, cfg, callSite(1))
	bm := &benchmark{run: run, def: d, stands: cfg.stands}
	benchmarksMu.Lock()
	benchmarks = append(benchmarks, bm)
	benchmarksMu.Unlock()
	return Benchmark{bm}
}

// StandsFor says a benchmark measures the work f does. Give it once per function.
func StandsFor[In, Out any](f Func[In, Out]) Option {
	return func(d *definition) {
		d.stands = append(d.stands, func() string {
			cap, err := describe(Context{context.Background()}, f, *new(In))
			if err != nil {
				return ""
			}
			return cap.handler.Name()
		})
	}
}

var (
	benchmarksMu sync.Mutex
	benchmarks   []*benchmark
)

// BenchmarkInfo describes a defined benchmark.
type BenchmarkInfo struct {
	Name string
	// Stands names the functions it measures.
	Stands []string
}

// Benchmarks lists every benchmark defined in this process, sorted by name.
func Benchmarks() []BenchmarkInfo {
	ensureNamesResolved()
	benchmarksMu.Lock()
	defer benchmarksMu.Unlock()
	out := make([]BenchmarkInfo, 0, len(benchmarks))
	for _, b := range benchmarks {
		info := BenchmarkInfo{Name: b.def.Name()}
		for _, name := range b.stands {
			if n := name(); n != "" {
				info.Stands = append(info.Stands, n)
			}
		}
		out = append(out, info)
	}
	slices.SortFunc(out, func(a, b BenchmarkInfo) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

// RunBenchmark runs the benchmark called name once, for about d, wherever ctx
// sends calls, and returns what it measured.
func RunBenchmark(ctx Context, name string, d time.Duration) (BenchSample, error) {
	ensureNamesResolved()
	benchmarksMu.Lock()
	i := slices.IndexFunc(benchmarks, func(b *benchmark) bool { return b.def.Name() == name })
	var b *benchmark
	if i >= 0 {
		b = benchmarks[i]
	}
	benchmarksMu.Unlock()
	if b == nil {
		return BenchSample{}, fmt.Errorf("flow: no benchmark %q is defined in this process", name)
	}
	return b.run(ctx, d)
}
