package wings

import (
	"log/slog"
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

// THE POINT: a kind's time per operation is each benchmark's time there weighed
// by the queued jobs it stands for, and unknown when a benchmark that counts was
// not measured there.
func TestBenchPerOpWeighsBenchmarksByTheQueue(t *testing.T) {
	recs := map[string]map[string]benchRecord{
		"board": {"a": {PerOp: time.Second}, "b": {PerOp: 3 * time.Second}},
		"fork":  {"a": {PerOp: 4 * time.Second}},
	}
	stands := map[string][]string{"board": {"Board"}, "fork": {"Fork"}}

	if got, ok := benchPerOp(recs, stands, map[string]int{"Board": 3, "Fork": 1}, "a"); !ok || got != 1750*time.Millisecond {
		t.Errorf("per op on a %s %v, want 1.75s", got, ok)
	}
	if _, ok := benchPerOp(recs, stands, map[string]int{"Board": 3, "Fork": 1}, "b"); ok {
		t.Error("b has no fork figure, yet was given one while forks are queued")
	}
	if got, ok := benchPerOp(recs, stands, map[string]int{"Board": 2}, "b"); !ok || got != 3*time.Second {
		t.Errorf("only boards queued: per op on b %s %v, want 3s", got, ok)
	}
	if got, ok := benchPerOp(recs, stands, nil, "a"); !ok || got != 2500*time.Millisecond {
		t.Errorf("nothing queued: per op on a %s %v, want every benchmark alike, 2.5s", got, ok)
	}
}

type rankRecorder struct {
	stubProvisioner
	r *Ranking
}

func (r *rankRecorder) Kinds() []Kind       { return nil }
func (r *rankRecorder) RankBy(rank Ranking) { r.r = &rank }

// THE POINT: a cluster hands a kinded provisioner the times kept for this build
// only, with the preference asked for; another build's results rank nothing.
func TestStartRanksKindsByThisBuildsBenchmarks(t *testing.T) {
	path := useBenchStore(t)
	id, _ := binaryID()
	f := benchFile{
		id:           {benchNap.Name(): {"quick": {PerOp: time.Second}, "slow": {PerOp: 4 * time.Second}}},
		"otherbuild": {benchNap.Name(): {"quick": {PerOp: time.Hour}}},
	}
	if err := f.save(path); err != nil {
		t.Fatal(err)
	}
	k := &rankRecorder{}
	c := &Cluster{log: slog.New(slog.DiscardHandler), pending: map[string]*pendingJob{}, cfg: Config{Prefer: PreferFastest}}
	c.rankByBenchmarks(k)
	if k.r == nil {
		t.Fatal("the provisioner was given nothing to rank by")
	}
	if k.r.Prefer != PreferFastest {
		t.Errorf("prefer %q, want fastest", k.r.Prefer)
	}
	quick, ok1 := k.r.PerOp("quick")
	slow, ok2 := k.r.PerOp("slow")
	if !ok1 || !ok2 || quick != time.Second || slow != 4*time.Second {
		t.Errorf("per op quick %s %v, slow %s %v; want this build's figures", quick, ok1, slow, ok2)
	}
	if _, ok := k.r.PerOp("unmeasured"); ok {
		t.Error("a kind never measured was given a figure")
	}
}

// THE POINT: with no benchmarks kept, the provisioner still learns the
// preference, so -prefer cheapest or the default value order applies.
func TestStartRanksWithoutBenchmarks(t *testing.T) {
	useBenchStore(t)
	k := &rankRecorder{}
	c := &Cluster{log: slog.New(slog.DiscardHandler), pending: map[string]*pendingJob{}}
	c.rankByBenchmarks(k)
	if k.r == nil || k.r.Prefer != PreferValue {
		t.Fatalf("ranking %+v, want the default preference", k.r)
	}
	if _, ok := k.r.PerOp("any"); ok {
		t.Error("a figure was given with nothing measured")
	}
}

type kindedCloud struct {
	*fakeCloud
	kinds []Kind
}

func (k kindedCloud) Kinds() []Kind  { return k.kinds }
func (k kindedCloud) RankBy(Ranking) {}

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
