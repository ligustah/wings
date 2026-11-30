package wings

import (
	"log/slog"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

var benchNap = flow.DefineBenchmark(func(ctx flow.Context, b *flow.B) error {
	for b.Loop() {
		time.Sleep(20 * time.Millisecond)
	}
	return nil
}, flow.WithName("test.bench.nap"), flow.StandsFor(slow))

func useBenchStore(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bench.json")
	old := benchStorePath
	benchStorePath = func() (string, error) { return path, nil }
	t.Cleanup(func() { benchStorePath = old })
	return path
}

// THE POINT: -bench runs a benchmark in every slot of a worker of each kind and
// keeps what it measured under this build, for a later Start to rank by.
func TestBenchKeepsWhatEachKindMeasured(t *testing.T) {
	useBenchStore(t)
	cfg := Config{Target: InProcess(), Concurrency: 3}
	if err := Bench(t.Context(), cfg, "^test\\.bench\\.nap$", 200*time.Millisecond); err != nil {
		t.Fatalf("Bench: %v", err)
	}
	f, _, err := loadBenchFile()
	if err != nil {
		t.Fatal(err)
	}
	id, _ := binaryID()
	r, ok := f[id][benchNap.Name()]["inprocess"]
	if !ok {
		t.Fatalf("no result kept for this build; kept %v", f)
	}
	if r.Slots != 3 || r.Ops < 3*5 {
		t.Errorf("result %+v, want all 3 slots looping, some 10 ops each", r)
	}
	if r.PerOp < 20*time.Millisecond || r.PerOp > 60*time.Millisecond {
		t.Errorf("per op %s, want about 20ms", r.PerOp)
	}
}

// THE POINT: a kind's cost is each benchmark's cost there weighed by the queued
// jobs it stands for, and unknown when a benchmark that counts has no price there.
func TestBenchCostWeighsBenchmarksByTheQueue(t *testing.T) {
	recs := map[string]map[string]benchRecord{
		"board": {"a": {USDPerOp: 1}, "b": {USDPerOp: 3}},
		"fork":  {"a": {USDPerOp: 4}},
	}
	stands := map[string][]string{"board": {"Board"}, "fork": {"Fork"}}

	if got, ok := benchCost(recs, stands, map[string]int{"Board": 3, "Fork": 1}, "a"); !ok || !nearly(got, (3*1+1*4)/4.0) {
		t.Errorf("cost on a %.3f %v, want 1.75", got, ok)
	}
	if _, ok := benchCost(recs, stands, map[string]int{"Board": 3, "Fork": 1}, "b"); ok {
		t.Error("b has no fork figure, yet was given a cost while forks are queued")
	}
	if got, ok := benchCost(recs, stands, map[string]int{"Board": 2}, "b"); !ok || got != 3 {
		t.Errorf("only boards queued: cost on b %.3f %v, want 3", got, ok)
	}
	if got, ok := benchCost(recs, stands, nil, "a"); !ok || !nearly(got, 2.5) {
		t.Errorf("nothing queued: cost on a %.3f %v, want every benchmark alike, 2.5", got, ok)
	}
}

type rankRecorder struct {
	stubProvisioner
	cost func(string) (float64, bool)
}

func (r *rankRecorder) Kinds() []Kind                            { return nil }
func (r *rankRecorder) RankBy(cost func(string) (float64, bool)) { r.cost = cost }

// THE POINT: a cluster hands a kinded provisioner the costs kept for this build
// only; another build's results rank nothing.
func TestStartRanksKindsByThisBuildsBenchmarks(t *testing.T) {
	path := useBenchStore(t)
	id, _ := binaryID()
	f := benchFile{
		id:           {benchNap.Name(): {"cheap": {USDPerOp: 0.001}, "dear": {USDPerOp: 0.004}}},
		"otherbuild": {benchNap.Name(): {"cheap": {USDPerOp: 9}}},
	}
	if err := f.save(path); err != nil {
		t.Fatal(err)
	}
	k := &rankRecorder{}
	c := &Cluster{log: slog.New(slog.DiscardHandler), pending: map[string]*pendingJob{}}
	c.rankByBenchmarks(k)
	if k.cost == nil {
		t.Fatal("the provisioner was given nothing to rank by")
	}
	cheap, ok1 := k.cost("cheap")
	dear, ok2 := k.cost("dear")
	if !ok1 || !ok2 || math.Abs(cheap-0.001) > 1e-12 || math.Abs(dear-0.004) > 1e-12 {
		t.Errorf("costs cheap %v %v, dear %v %v; want this build's figures", cheap, ok1, dear, ok2)
	}
	if _, ok := k.cost("unmeasured"); ok {
		t.Error("a kind never measured was given a cost")
	}
}

type kindedCloud struct {
	*fakeCloud
	kinds []Kind
}

func (k kindedCloud) Kinds() []Kind                       { return k.kinds }
func (k kindedCloud) RankBy(func(string) (float64, bool)) {}

// THE POINT: every kind is measured at once, each on a machine of its own, and
// each kind's result is kept under its name.
func TestBenchMeasuresEveryKindOnItsOwnMachine(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	useBenchStore(t)
	a, b := newFakeCloud(t), newFakeCloud(t)
	prov := kindedCloud{fakeCloud: a, kinds: []Kind{{Name: "a", Provisioner: a.provisioner()}, {Name: "b", Provisioner: b.provisioner()}}}
	cfg := Config{Target: Remote(prov), Concurrency: 2}
	if err := Bench(t.Context(), cfg, `^test\.bench\.nap$`, 300*time.Millisecond); err != nil {
		t.Fatalf("Bench: %v", err)
	}
	f, _, err := loadBenchFile()
	if err != nil {
		t.Fatal(err)
	}
	id, _ := binaryID()
	for _, kind := range []string{"a", "b"} {
		if r, ok := f[id][benchNap.Name()][kind]; !ok || r.Slots != 2 || r.Ops == 0 {
			t.Errorf("kind %s: result %+v %v, want both slots measured", kind, r, ok)
		}
	}
	if len(a.calls.provision) != 1 || len(b.calls.provision) != 1 {
		t.Errorf("machines made: a %d, b %d; want one of each kind", len(a.calls.provision), len(b.calls.provision))
	}
	if n := a.existing() + b.existing(); n != 0 {
		t.Errorf("%d machines still up after the benchmark", n)
	}
}
