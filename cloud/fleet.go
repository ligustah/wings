package cloud

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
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

// Fleet is the provisioner [New] returns. Besides [wings.Reattacher] and
// [wings.Releaser] it is [wings.JobSized] and [wings.Kinded], with one kind per machine type.
type Fleet struct {
	entries []*entry
	s       *shared
}

var (
	_ wings.Reattacher = (*Fleet)(nil)
	_ wings.Releaser   = (*Fleet)(nil)
	_ wings.JobSized   = (*Fleet)(nil)
	_ wings.Kinded     = (*Fleet)(nil)
)

// shared is what a fleet and the kinds it was split into have in common.
type shared struct {
	opts Options
	dial func(ctx context.Context, addr string, a Access, key sshSigner, opts Options) (conn, error)
	all  []*entry

	slots       atomic.Pointer[func(wings.MachineSize) int]
	rank        atomic.Pointer[wings.Ranking]
	priceLogged sync.Once
}

// ErrNotOffered is what [Offer.Price] returns, wrapped or not, when its zone
// does not sell its machine type. The offer is then never tried.
var ErrNotOffered = errors.New("not offered here")

// Refresh periods for a price that does not say how long it holds, and for
// one whose lookup failed.
var (
	defaultPriceValidity = time.Hour
	failedPriceRetry     = 10 * time.Minute
)

// pricesLogged is how many of the cheapest offers' prices are logged.
const pricesLogged = 12

// priceWait bounds how long a provision waits on price lookups still out, after
// which it takes the offers in the order given.
var priceWait = 30 * time.Second

// SizeJobs implements [wings.JobSized], and starts looking up prices.
func (f *Fleet) SizeJobs(slots func(wings.MachineSize) int) {
	f.s.slots.Store(&slots)
	f.refreshPrices(context.Background())
	f.s.logPrices()
}

// Kinds implements [wings.Kinded]: one kind per machine type its zones sell
// that holds a job, tried across them. It waits up to priceWait to learn which do.
func (f *Fleet) Kinds() []wings.Kind {
	f.refreshPrices(context.Background())
	f.awaitPrices(context.Background())
	var out []wings.Kind
	byType := map[string]*Fleet{}
	slots := f.s.slotsFunc()
	for _, e := range f.entries {
		if e.notOffered.Load() || !e.fits(slots) {
			continue
		}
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
func (f *Fleet) RankBy(r wings.Ranking) { f.s.rank.Store(&r) }

// String names its offers, e.g. "europe-west1-b/n4-highcpu-8".
func (f *Fleet) String() string {
	if len(f.entries) == 1 {
		return f.entries[0].String()
	}
	return fmt.Sprintf("%d offers", len(f.entries))
}

func (f *Fleet) Provision(ctx context.Context, leases []string) ([]wings.Machine, error) {
	f.refreshPrices(ctx)
	f.awaitPrices(ctx)
	order := f.order()
	if len(order) == 0 {
		return nil, fmt.Errorf("wings: no zone listed sells %s with room for a job", f.typesListed())
	}
	return chain(order).Provision(ctx, leases)
}

// Reattach asks every zone offered, sold or not: a machine made before its type
// stopped being offered still runs. A lease is looked up once per zone, since
// Find goes by the lease alone, and a machine found goes to its zone's offer of
// its own type.
func (f *Fleet) Reattach(ctx context.Context, leases []string) ([]wings.Machine, error) {
	f.refreshPrices(ctx)
	askers := f.onePerZone()
	found := make([][]wings.Machine, len(askers))
	errs := make([]error, len(askers))
	var wg sync.WaitGroup
	for i, e := range askers {
		wg.Go(func() { found[i], errs[i] = e.reattach(ctx, leases, f.ownerOf) })
	}
	wg.Wait()
	// A cloud whose lookup spans zones finds a machine from each: keep one, and
	// drop the others' connections without deleting the machine.
	var out []wings.Machine
	seen := map[string]bool{}
	for _, m := range slices.Concat(found...) {
		if seen[m.ID()] {
			if d, ok := m.(*machine); ok && d.ssh != nil {
				_ = d.ssh.Close()
			}
			continue
		}
		seen[m.ID()] = true
		out = append(out, m)
	}
	if len(out) == 0 {
		return nil, errors.Join(errs...)
	}
	return out, nil
}

func (f *Fleet) onePerZone() []*entry {
	var out []*entry
	zones := map[string]bool{}
	for _, e := range f.entries {
		if !zones[e.o.Zone()] {
			zones[e.o.Zone()] = true
			out = append(out, e)
		}
	}
	return out
}

// releasesAtOnce bounds the leases released in parallel, to stay within a
// cloud's API rate limit.
const releasesAtOnce = 64

// Release implements [wings.Releaser], asking every zone offered, as Reattach
// does. A lease's zones go one after another: a cloud that looks across zones
// would otherwise be asked to delete the same machine several times at once.
func (f *Fleet) Release(ctx context.Context, leases []string) error {
	askers := f.onePerZone()
	errs := make([]error, len(leases))
	slots := make(chan struct{}, releasesAtOnce)
	var wg sync.WaitGroup
	for i, lease := range leases {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			for _, e := range askers {
				if err := e.o.Release(ctx, lease); err != nil {
					errs[i] = errors.Join(errs[i], fmt.Errorf("wings: release %s in %s: %w", lease, e.o.Zone(), err))
				}
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// ownerOf is the offer a machine asker found belongs to: its zone's offer of the
// machine's type, or asker when the type is unknown or not offered.
func (f *Fleet) ownerOf(asker *entry, inst Instance) *entry {
	t, ok := inst.(Typed)
	if !ok {
		return asker
	}
	for _, e := range f.entries {
		if e.o.Zone() == asker.o.Zone() && e.o.Type() == t.Type() {
			return e
		}
	}
	return asker
}

func (f *Fleet) typesListed() string {
	var types []string
	for _, e := range f.entries {
		if !slices.Contains(types, e.o.Type()) {
			types = append(types, e.o.Type())
		}
	}
	return strings.Join(types, ", ")
}

func chain(order []*entry) wings.Reattacher {
	specs := make([]wings.ProvisionerSpec, len(order))
	for i, e := range order {
		specs[i] = wings.ProvisionerSpec{Provisioner: e}
	}
	return wings.Provisioners(specs...).(wings.Reattacher)
}

// order is the offers sold whose machines hold a job, as they are to be tried:
// in the order given until every lookup is over, then cheapest per job, those
// whose price was not found last, then as the ranking prefers once benchmarks
// cover every type.
func (f *Fleet) order() []*entry {
	slots := f.s.slotsFunc()
	order := slices.DeleteFunc(slices.Clone(f.entries), func(e *entry) bool { return e.notOffered.Load() || !e.fits(slots) })
	priced := !slices.ContainsFunc(order, func(e *entry) bool { return !e.priced.Load() })
	if priced {
		slices.SortStableFunc(order, func(a, b *entry) int {
			pa, pb := a.perJob(slots), b.perJob(slots)
			if (pa == 0) != (pb == 0) {
				return cmp.Compare(pb, pa)
			}
			return cmp.Compare(pa, pb)
		})
		priced = !slices.ContainsFunc(order, func(e *entry) bool { return e.perJob(slots) == 0 })
	}
	r := f.s.rank.Load()
	if r == nil || r.PerOp == nil || r.Prefer == wings.PreferCheapest || r.Prefer != wings.PreferFastest && !priced {
		return order
	}
	perOp := map[string]time.Duration{}
	for _, e := range order {
		v, ok := r.PerOp(e.o.Type())
		if !ok {
			return order
		}
		perOp[e.o.Type()] = v
	}
	key := func(e *entry) float64 {
		if r.Prefer == wings.PreferFastest {
			return float64(perOp[e.o.Type()])
		}
		return e.perJob(slots) * perOp[e.o.Type()].Hours()
	}
	slices.SortStableFunc(order, func(a, b *entry) int { return cmp.Compare(key(a), key(b)) })
	return order
}

func (f *Fleet) refreshPrices(ctx context.Context) {
	for _, e := range f.entries {
		e.refreshPrice(ctx)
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

func (s *shared) slotsFunc() func(wings.MachineSize) int {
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
		order := slices.DeleteFunc(slices.Clone(s.all), func(e *entry) bool { return e.price().CPUs <= 0 || !e.fits(slots) })
		slices.SortStableFunc(order, func(a, b *entry) int { return cmp.Compare(a.perJob(slots), b.perJob(slots)) })
		for i, e := range order {
			if i == pricesLogged {
				s.opts.Logger.Info("wings: more machine prices not shown", "offers", len(order)-i)
				break
			}
			p := e.price()
			jobs := slots(p.size())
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

	quote      atomic.Pointer[Price]
	priced     atomic.Bool // a lookup has finished
	notOffered atomic.Bool

	priceMu  sync.Mutex
	looking  bool
	checked  time.Time
	validFor time.Duration

	mu           sync.Mutex
	refusal      error
	refusedUntil time.Time
}

func (e *entry) String() string { return e.o.Zone() + "/" + e.o.Type() }

// refreshPrice starts reading the offer's price in the background, so a create
// does not wait on it, when it has not been read yet or has run out. A failed
// read keeps the last price, and is tried again a while later.
func (e *entry) refreshPrice(ctx context.Context) {
	e.priceMu.Lock()
	due := !e.looking && !e.notOffered.Load() && (e.checked.IsZero() || time.Since(e.checked) >= e.validFor)
	e.looking = e.looking || due
	e.priceMu.Unlock()
	if !due {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		defer cancel()
		p, err := e.o.Price(ctx)
		valid := cmp.Or(p.ValidFor, defaultPriceValidity)
		old := e.quote.Load()
		log := e.s.opts.Logger.With("type", e.o.Type(), "zone", e.o.Zone())
		switch {
		case errors.Is(err, ErrNotOffered):
			e.notOffered.Store(true)
			log.Info("wings: machine type not offered here; not tried", "err", err)
		case err != nil && old == nil:
			valid = failedPriceRetry
			log.Info("wings: machines will be placed without their price", "err", err)
		case err != nil:
			valid = failedPriceRetry
			log.Info("wings: could not refresh a machine price; keeping the last", "usd_per_hour", old.PerHour, "err", err)
		default:
			e.quote.Store(&p)
			if old != nil && math.Abs(p.PerHour-old.PerHour) > old.PerHour/100 {
				log.Info("wings: machine price changed", "usd_per_hour", fmt.Sprintf("%.4f", p.PerHour),
					"was", fmt.Sprintf("%.4f", old.PerHour))
			}
		}
		e.priced.Store(true)
		e.s.logPrices()
		e.priceMu.Lock()
		e.looking, e.checked, e.validFor = false, time.Now(), valid
		e.priceMu.Unlock()
	}()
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
func (e *entry) perJob(slots func(wings.MachineSize) int) float64 {
	p := e.price()
	if p.CPUs <= 0 {
		return 0
	}
	jobs := p.CPUs
	if slots != nil {
		jobs = max(1, slots(p.size()))
	}
	return p.PerHour / float64(jobs)
}

// fits is false only for a machine whose size is known and holds no job.
func (e *entry) fits(slots func(wings.MachineSize) int) bool {
	p := e.price()
	return slots == nil || p.CPUs <= 0 || slots(p.size()) > 0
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
	m.log.Debug("wings: instance ready")
	return m, nil
}

// reattach finds machines a previous coordinator made in e's zone and lets this
// one back in with a fresh key, since that coordinator's died with it. Each
// machine belongs to the offer owner names.
func (e *entry) reattach(ctx context.Context, leases []string, owner func(*entry, Instance) *entry) ([]wings.Machine, error) {
	key, a, err := e.access()
	if err != nil {
		return nil, err
	}
	found := make([]wings.Machine, len(leases))
	var wg sync.WaitGroup
	for i, lease := range leases {
		wg.Go(func() {
			m, err := e.reattachOne(ctx, lease, key, a, owner)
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

func (e *entry) reattachOne(ctx context.Context, lease string, key sshSigner, a Access, owner func(*entry, Instance) *entry) (wings.Machine, error) {
	inst, err := e.o.Find(ctx, lease, a)
	if err != nil {
		return nil, err
	}
	m := owner(e, inst).machine(lease, inst)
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
