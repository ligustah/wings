package wings

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/ligustah/wings/flow"
)

// Kinded is a [Provisioner] that makes machines of several kinds, such as a
// cloud's machine types. Optional: with it, -bench measures every kind, and a
// cluster has it prefer the kind its benchmarks found cheapest.
type Kinded interface {
	Provisioner

	// Kinds returns a provisioner for each kind of machine, under its name.
	Kinds() []Kind

	// RankBy has Provision order its kinds as r says.
	RankBy(r Ranking)
}

// Ranking is how a [Kinded] provisioner orders its kinds.
type Ranking struct {
	Prefer Preference
	// PerOp is how long one operation of the work queued takes on one slot of
	// kind, as benchmarks of this build measured it; false for a kind without a
	// figure, and then the provisioner keeps its price order.
	PerOp func(kind string) (time.Duration, bool)
}

// Preference is what a [Ranking] puts first.
type Preference string

const (
	// PreferValue puts first the kind whose PerOp costs least at its price now.
	// The default.
	PreferValue Preference = "value"
	// PreferFastest puts first the kind with the shortest PerOp.
	PreferFastest Preference = "fastest"
	// PreferCheapest puts first the kind cheapest per job-hour, benchmarks aside.
	PreferCheapest Preference = "cheapest"
)

func (p Preference) valid() bool {
	return p == "" || p == PreferValue || p == PreferFastest || p == PreferCheapest
}

// Kind is one kind of machine a [Kinded] provisioner makes.
type Kind struct {
	Name        string
	Provisioner Provisioner
}

// benchRecord is what a benchmark measured on one kind of machine.
type benchRecord struct {
	PerOp      time.Duration `json:"perOp"`
	Ops        int           `json:"ops"`
	Slots      int           `json:"slots"`
	USDPerHour float64       `json:"usdPerHour,omitempty"`
	// USDPerOp is one slot's share of the machine's price over one operation;
	// zero when the price is not known.
	USDPerOp float64   `json:"usdPerOp,omitempty"`
	At       time.Time `json:"at"`
}

// benchFile is the results kept on this computer: by binary, then benchmark,
// then kind. A binary's results say nothing of another build's.
type benchFile map[string]map[string]map[string]benchRecord

// benchStorePath is where results are kept.
var benchStorePath = func() (string, error) {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "wings", "bench.json"), nil
}

func loadBenchFile() (benchFile, string, error) {
	path, err := benchStorePath()
	if err != nil {
		return nil, "", err
	}
	f := benchFile{}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return f, path, nil
	}
	if err != nil {
		return nil, path, err
	}
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, path, fmt.Errorf("wings: read benchmark results %s: %w", path, err)
	}
	return f, path, nil
}

func (f benchFile) save(path string) error {
	b, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// binaryID names this build: a digest of the running executable, which embeds
// the worker it deploys.
var binaryID = sync.OnceValues(func() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	f, err := os.Open(exe)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil))[:16], nil
})

// benchKinds is what -bench measures: each kind a Kinded provisioner makes, or
// the one target cfg names.
func benchKinds(cfg Config) []Kind {
	if k, ok := cfg.Target.prov.(Kinded); ok {
		return k.Kinds()
	}
	return []Kind{{Name: targetName(cfg.Target.kind), Provisioner: cfg.Target.prov}}
}

// Bench runs every benchmark whose name matches pattern on one machine of each
// kind cfg's target makes, every slot busy with it for about d, and keeps what
// they measured for this build on this computer, where a later [Start] of the
// same build ranks the kinds by it.
func Bench(ctx context.Context, cfg Config, pattern string, d time.Duration) error {
	re, err := regexp.Compile(pattern)
	if err != nil {
		return fmt.Errorf("wings: -bench %q: %w", pattern, err)
	}
	var names []string
	for _, b := range flow.Benchmarks() {
		if re.MatchString(b.Name) {
			names = append(names, b.Name)
		}
	}
	if len(names) == 0 {
		return fmt.Errorf("wings: no benchmark matches %q", pattern)
	}
	id, err := binaryID()
	if err != nil {
		return fmt.Errorf("wings: name this build: %w", err)
	}
	log := cfg.logger()

	var (
		mu   sync.Mutex
		got  = map[string]map[string]benchRecord{}
		errs []error
		wg   sync.WaitGroup
	)
	for _, k := range benchKinds(cfg) {
		wg.Go(func() {
			recs, err := benchKind(ctx, cfg, k, names, d, log.With("kind", k.Name))
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, fmt.Errorf("wings: benchmark on %s: %w", k.Name, err))
			}
			for name, r := range recs {
				if got[name] == nil {
					got[name] = map[string]benchRecord{}
				}
				got[name][k.Name] = r
			}
		})
	}
	wg.Wait()
	logBenchSummary(log, got)

	if len(got) > 0 {
		f, path, err := loadBenchFile()
		if err != nil {
			return errors.Join(append(errs, err)...)
		}
		if f[id] == nil {
			f[id] = map[string]map[string]benchRecord{}
		}
		for name, kinds := range got {
			if f[id][name] == nil {
				f[id][name] = map[string]benchRecord{}
			}
			for kind, r := range kinds {
				f[id][name][kind] = r
			}
		}
		if err := f.save(path); err != nil {
			errs = append(errs, fmt.Errorf("wings: keep benchmark results: %w", err))
		} else {
			log.Info("wings: benchmark results kept", "path", path, "build", id)
		}
	}
	return errors.Join(errs...)
}

// benchKind brings up one worker of kind k and runs each benchmark on all its
// slots at once, so they contend as real work does.
func benchKind(ctx context.Context, cfg Config, k Kind, names []string, d time.Duration, log *slog.Logger) (map[string]benchRecord, error) {
	dir, err := os.MkdirTemp("", "wings-bench-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)

	kc := cfg
	if k.Provisioner != nil {
		kc.Target = Remote(k.Provisioner)
	}
	kc.Workers, kc.Scaling, kc.Dir, kc.UI, kc.Logger = 1, Scaling{}, dir, "", log
	kc.Inherit, kc.given = false, nil
	c, err := Start(ctx, kc)
	if err != nil {
		return nil, err
	}
	defer func() { _ = c.Stop(context.WithoutCancel(ctx)) }()

	slots, price, err := c.benchWorker(ctx)
	if err != nil {
		return nil, err
	}
	out := map[string]benchRecord{}
	for _, name := range names {
		samples := make([]flow.BenchSample, slots)
		errs := make([]error, slots)
		var wg sync.WaitGroup
		for i := range slots {
			wg.Go(func() { samples[i], errs[i] = flow.RunBenchmark(c.Bind(ctx), name, d) })
		}
		wg.Wait()
		if err := errors.Join(errs...); err != nil {
			return out, fmt.Errorf("%s: %w", name, err)
		}
		var total flow.BenchSample
		for _, s := range samples {
			total.Ops += s.Ops
			total.Elapsed += s.Elapsed
		}
		r := benchRecord{PerOp: total.PerOp(), Ops: total.Ops, Slots: slots, USDPerHour: price, At: time.Now()}
		if price > 0 {
			r.USDPerOp = price / float64(slots) * r.PerOp.Hours()
		}
		out[name] = r
		log.Info("wings: benchmark", "name", name, "per_op", r.PerOp.Round(time.Millisecond), "ops", r.Ops,
			"slots", slots, "usd_per_op", fmt.Sprintf("%.6f", r.USDPerOp))
	}
	return out, nil
}

// benchWorker waits for the cluster's one worker to say how many slots it has,
// and returns them with its machine's price.
func (c *Cluster) benchWorker(ctx context.Context) (slots int, price float64, err error) {
	deadline := time.Now().Add(remoteDialTimeout)
	for {
		c.mu.Lock()
		for _, w := range c.workers {
			if w.available() {
				slots, price = c.slotsOf(w), w.price()
			}
		}
		c.mu.Unlock()
		if slots > 0 {
			return slots, price, nil
		}
		if time.Now().After(deadline) {
			return 0, 0, errors.New("the worker never said how many slots it has")
		}
		if !sleepCtx(ctx, 100*time.Millisecond) {
			return 0, 0, ctx.Err()
		}
	}
}

// rankByBenchmarks has a Kinded provisioner order its kinds as Config.Prefer
// says, by the results kept for this build for the work now queued.
func (c *Cluster) rankByBenchmarks(k Kinded) {
	r := Ranking{Prefer: cmp.Or(c.cfg.Prefer, PreferValue), PerOp: func(string) (time.Duration, bool) { return 0, false }}
	defer func() { k.RankBy(r) }()
	id, err := binaryID()
	if err != nil {
		return
	}
	f, _, err := loadBenchFile()
	if err != nil {
		c.log.Warn("wings: machines are ranked without benchmarks", "err", err)
		return
	}
	recs := f[id]
	if len(recs) == 0 {
		return
	}
	stands := map[string][]string{}
	for _, b := range flow.Benchmarks() {
		if recs[b.Name] != nil {
			stands[b.Name] = b.Stands
		}
	}
	c.log.Info("wings: ranking machines by benchmark", "benchmarks", len(stands), "build", id, "prefer", r.Prefer)
	r.PerOp = func(kind string) (time.Duration, bool) {
		return benchPerOp(recs, stands, c.queuedFuncs(), kind)
	}
}

// benchPerOp is how long an operation of the work queued takes on one slot of
// kind: each benchmark's time there weighed by how many queued jobs it stands
// for, every benchmark alike when it stands for none. False when a benchmark
// that counts was not measured on kind.
func benchPerOp(recs map[string]map[string]benchRecord, stands map[string][]string, queued map[string]int, kind string) (time.Duration, bool) {
	weights := map[string]float64{}
	var total float64
	for name, fns := range stands {
		for _, fn := range fns {
			weights[name] += float64(queued[fn])
		}
		total += weights[name]
	}
	if total == 0 {
		for name := range stands {
			weights[name] = 1
			total++
		}
	}
	if total == 0 {
		return 0, false
	}
	var perOp float64
	for name, w := range weights {
		if w == 0 {
			continue
		}
		r, ok := recs[name][kind]
		if !ok || r.PerOp <= 0 {
			return 0, false
		}
		perOp += w * float64(r.PerOp)
	}
	return time.Duration(perOp / total), true
}

// queuedFuncs counts the jobs waiting for a slot, by function.
func (c *Cluster) queuedFuncs() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]int{}
	for _, p := range c.pending {
		if p.wantsSlot() {
			out[p.job.Func]++
		}
	}
	return out
}

// logBenchSummary logs each benchmark's results, cheapest per operation first,
// the unpriced last.
func logBenchSummary(log *slog.Logger, got map[string]map[string]benchRecord) {
	for _, name := range slices.Sorted(maps.Keys(got)) {
		kinds := slices.Collect(maps.Keys(got[name]))
		slices.SortFunc(kinds, func(a, b string) int {
			ra, rb := got[name][a], got[name][b]
			if (ra.USDPerOp == 0) != (rb.USDPerOp == 0) {
				return cmp.Compare(ra.USDPerOp, rb.USDPerOp) * -1
			}
			return cmp.Or(cmp.Compare(ra.USDPerOp, rb.USDPerOp), cmp.Compare(ra.PerOp, rb.PerOp))
		})
		for _, kind := range kinds {
			r := got[name][kind]
			log.Info("wings: benchmark result", "name", name, "kind", kind, "usd_per_op", fmt.Sprintf("%.6f", r.USDPerOp),
				"per_op", r.PerOp.Round(time.Millisecond), "slots", r.Slots, "usd_per_hour", fmt.Sprintf("%.4f", r.USDPerHour))
		}
	}
}
