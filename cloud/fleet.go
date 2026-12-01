package cloud

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ligustah/wings"
)

// New returns a [wings.Provisioner] that makes machines from offers, in the
// order given until every offer's price is known, then cheapest per job first,
// and once benchmarks have priced every type, cheapest by them. An offer that
// fails or comes up short spills its machines to the next, and one its cloud
// refused is passed over for as long as [Offer.Refusal] says.
func New(offers []Offer, opts Options) wings.Provisioner {
	s := &shared{opts: opts.withDefaults(), dial: dialSSH}
	f := &Fleet{s: s}
	for _, o := range offers {
		f.entries = append(f.entries, &entry{o: o, s: s})
	}
	s.all = f.entries
	return f
}

// Fleet is the provisioner [New] returns. Besides [wings.Reattacher] it is
// [wings.JobSized] and [wings.Kinded], with one kind per machine type.
type Fleet struct {
	entries []*entry
	s       *shared
}

var (
	_ wings.Reattacher = (*Fleet)(nil)
	_ wings.JobSized   = (*Fleet)(nil)
	_ wings.Kinded     = (*Fleet)(nil)
)

// shared is what a fleet and the kinds it was split into have in common.
type shared struct {
	opts Options
	dial func(ctx context.Context, addr string, a Access, key sshSigner, opts Options) (conn, error)
	all  []*entry

	slots       atomic.Pointer[func(cpus, cores int) int]
	cost        atomic.Pointer[func(kind string) (float64, bool)]
	priceLogged sync.Once
}

// priceWait bounds how long a provision waits on price lookups still out, after
// which it takes the offers in the order given.
var priceWait = 30 * time.Second

// SizeJobs implements [wings.JobSized], and starts looking up prices.
func (f *Fleet) SizeJobs(slots func(cpus, cores int) int) {
	f.s.slots.Store(&slots)
	f.lookUpPrices(context.Background())
	f.s.logPrices()
}

// Kinds implements [wings.Kinded]: one kind per machine type, tried across its
// zones.
func (f *Fleet) Kinds() []wings.Kind {
	var out []wings.Kind
	byType := map[string]*Fleet{}
	for _, e := range f.entries {
		t := e.o.Type()
		k := byType[t]
		if k == nil {
			k = &Fleet{s: f.s}
			byType[t] = k
			out = append(out, wings.Kind{Name: t, Provisioner: k})
		}
		k.entries = append(k.entries, e)
	}
	return out
}

// RankBy implements [wings.Kinded].
func (f *Fleet) RankBy(cost func(kind string) (float64, bool)) { f.s.cost.Store(&cost) }

// String names its offers, e.g. "europe-west1-b/n4-highcpu-8".
func (f *Fleet) String() string {
	if len(f.entries) == 1 {
		return f.entries[0].String()
	}
	return fmt.Sprintf("%d offers", len(f.entries))
}

func (f *Fleet) Provision(ctx context.Context, leases []string) ([]wings.Machine, error) {
	f.lookUpPrices(ctx)
	f.awaitPrices(ctx)
	return f.chain().Provision(ctx, leases)
}

func (f *Fleet) Reattach(ctx context.Context, leases []string) ([]wings.Machine, error) {
	f.lookUpPrices(ctx)
	return f.chain().Reattach(ctx, leases)
}

func (f *Fleet) chain() wings.Reattacher {
	order := f.order()
	specs := make([]wings.ProvisionerSpec, len(order))
	for i, e := range order {
		specs[i] = wings.ProvisionerSpec{Provisioner: e}
	}
	return wings.Provisioners(specs...).(wings.Reattacher)
}

// order is the offers as they are to be tried.
func (f *Fleet) order() []*entry {
	slots := f.s.slotsFunc()
	order := slices.Clone(f.entries)
	if !slices.ContainsFunc(order, func(e *entry) bool { return e.perJob(slots) == 0 }) {
		slices.SortStableFunc(order, func(a, b *entry) int { return cmp.Compare(a.perJob(slots), b.perJob(slots)) })
	}
	if cost := f.s.cost.Load(); cost != nil {
		measured := map[string]float64{}
		for _, e := range order {
			v, ok := (*cost)(e.o.Type())
			if !ok {
				return order
			}
			measured[e.o.Type()] = v
		}
		slices.SortStableFunc(order, func(a, b *entry) int {
			return cmp.Compare(measured[a.o.Type()], measured[b.o.Type()])
		})
	}
	return order
}

func (f *Fleet) lookUpPrices(ctx context.Context) {
	for _, e := range f.entries {
		e.lookUpPrice(ctx)
	}
}

// awaitPrices waits for every price lookup to finish, up to priceWait, so the
// first machines are the cheapest rather than the first listed.
func (f *Fleet) awaitPrices(ctx context.Context) {
	unpriced := func() bool { return slices.ContainsFunc(f.entries, func(e *entry) bool { return !e.priced.Load() }) }
	if !unpriced() {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, priceWait)
	defer cancel()
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for unpriced() {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *shared) slotsFunc() func(cpus, cores int) int {
	if p := s.slots.Load(); p != nil {
		return *p
	}
	return nil
}

// logPrices logs every offer's price, cheapest per job first, once all the
// lookups are over and jobs are sized. An offer whose price was not found is
// left out.
func (s *shared) logPrices() {
	slots := s.slotsFunc()
	if slots == nil || slices.ContainsFunc(s.all, func(e *entry) bool { return !e.priced.Load() }) {
		return
	}
	s.priceLogged.Do(func() {
		order := slices.Clone(s.all)
		slices.SortStableFunc(order, func(a, b *entry) int { return cmp.Compare(a.perJob(slots), b.perJob(slots)) })
		for _, e := range order {
			p := e.price()
			if p.CPUs <= 0 {
				continue
			}
			jobs := max(1, slots(p.CPUs, p.Cores))
			s.opts.Logger.Info("wings: machine price", "type", e.o.Type(), "zone", e.o.Zone(), "spot", p.Spot,
				"usd_per_job_hour", fmt.Sprintf("%.4f", p.PerHour/float64(jobs)), "jobs", jobs,
				"usd_per_hour", fmt.Sprintf("%.4f", p.PerHour))
		}
	})
}

// entry is one offer as a provisioner: its price once looked up, and why its
// cloud refused it last.
type entry struct {
	o Offer
	s *shared

	priceOnce sync.Once
	quote     atomic.Pointer[Price]
	priced    atomic.Bool

	mu           sync.Mutex
	refusal      error
	refusedUntil time.Time
}

var _ wings.Reattacher = (*entry)(nil)

func (e *entry) String() string { return e.o.Zone() + "/" + e.o.Type() }

// lookUpPrice starts reading the offer's price, once and in the background, so
// a create does not wait on it. Failure is logged and leaves the price unknown.
func (e *entry) lookUpPrice(ctx context.Context) {
	e.priceOnce.Do(func() {
		go func() {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			defer cancel()
			p, err := e.o.Price(ctx)
			if err != nil {
				e.s.opts.Logger.Info("wings: machines will be placed without their price",
					"type", e.o.Type(), "zone", e.o.Zone(), "err", err)
			} else {
				e.quote.Store(&p)
			}
			e.priced.Store(true)
			e.s.logPrices()
		}()
	})
}

func (e *entry) price() Price {
	if p := e.quote.Load(); p != nil {
		return *p
	}
	return Price{}
}

// perJob is what one job's slot costs per hour, given how many jobs a machine
// of so many vCPUs and cores runs (one per vCPU when slots is nil); zero until
// known.
func (e *entry) perJob(slots func(cpus, cores int) int) float64 {
	p := e.price()
	if p.CPUs <= 0 {
		return 0
	}
	jobs := p.CPUs
	if slots != nil {
		jobs = max(1, slots(p.CPUs, p.Cores))
	}
	return p.PerHour / float64(jobs)
}

func (e *entry) refused(now time.Time) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.refusal == nil || !e.refusedUntil.IsZero() && now.After(e.refusedUntil) {
		return nil
	}
	return e.refusal
}

func (e *entry) noteRefusal(err error, now time.Time) {
	d := e.o.Refusal(err)
	if d == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if d == Forever {
		e.refusedUntil = time.Time{}
		e.refusal = fmt.Errorf("wings: not asked again: %w", err)
		return
	}
	e.refusedUntil = now.Add(d)
	e.refusal = fmt.Errorf("wings: not asked again until %s: %w", e.refusedUntil.Format(time.TimeOnly), err)
}

// Provision creates one machine per lease in parallel and returns once each
// accepts SSH.
func (e *entry) Provision(ctx context.Context, leases []string) ([]wings.Machine, error) {
	if err := e.refused(time.Now()); err != nil {
		return nil, err
	}
	key, a, err := e.access()
	if err != nil {
		return nil, err
	}
	machines := make([]wings.Machine, len(leases))
	errs := make([]error, len(leases))
	var wg sync.WaitGroup
	for i, lease := range leases {
		wg.Go(func() { machines[i], errs[i] = e.createOne(ctx, lease, key, a) })
	}
	wg.Wait()

	var got []wings.Machine
	for i, m := range machines {
		if errs[i] != nil {
			e.noteRefusal(errs[i], time.Now())
			continue
		}
		got = append(got, m)
	}
	return got, errors.Join(errs...)
}

func (e *entry) createOne(ctx context.Context, lease string, key sshSigner, a Access) (wings.Machine, error) {
	log := e.s.opts.Logger.With("lease", lease)
	log.Info("wings: creating instance", "type", e.o.Type(), "zone", e.o.Zone())
	inst, err := e.o.Create(ctx, lease, a)
	if inst == nil {
		if err == nil {
			err = errors.New("the cloud returned no instance")
		}
		return nil, fmt.Errorf("wings: create %s: %w", lease, err)
	}
	m := e.machine(lease, inst)
	if err == nil {
		err = m.connect(ctx, key, a, "wings: waiting for ssh", "never accepted ssh")
	}
	if err != nil {
		_ = m.Close(context.WithoutCancel(ctx))
		return nil, fmt.Errorf("wings: instance %s: %w", inst.Name(), err)
	}
	m.log.Info("wings: instance ready")
	return m, nil
}

// Reattach finds machines a previous coordinator made and lets this one back
// in with a fresh key, since that coordinator's died with it.
func (e *entry) Reattach(ctx context.Context, leases []string) ([]wings.Machine, error) {
	key, a, err := e.access()
	if err != nil {
		return nil, err
	}
	found := make([]wings.Machine, len(leases))
	var wg sync.WaitGroup
	for i, lease := range leases {
		wg.Go(func() {
			m, err := e.reattachOne(ctx, lease, key, a)
			if err != nil {
				// Expected: a lease whose machine was taken back or never made.
				e.s.opts.Logger.Info("wings: machine not recovered", "lease", lease, "err", err)
				return
			}
			found[i] = m
		})
	}
	wg.Wait()
	var out []wings.Machine
	for _, m := range found {
		if m != nil {
			out = append(out, m)
		}
	}
	return out, nil
}

func (e *entry) reattachOne(ctx context.Context, lease string, key sshSigner, a Access) (wings.Machine, error) {
	inst, err := e.o.Find(ctx, lease, a)
	if err != nil {
		return nil, err
	}
	m := e.machine(lease, inst)
	if err := m.connect(ctx, key, a, "wings: reconnecting to a recovered instance", "never accepted the new key"); err != nil {
		return nil, err
	}
	m.log.Info("wings: recovered instance", "ip", inst.Addr())
	return m, nil
}

func (e *entry) machine(lease string, inst Instance) *machine {
	return &machine{
		lease: lease,
		inst:  inst,
		e:     e,
		log:   e.s.opts.Logger.With("instance", inst.Name(), "lease", lease),
	}
}
