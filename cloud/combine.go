package cloud

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/ligustah/wings"
)

var _ wings.Combiner = (*Fleet)(nil)

// Combine implements [wings.Combiner] over fleets, which must all be ones [New]
// made. Mixed, they become one fleet whose offers are ranked together, with
// f's options and the longest boot timeout among them. Otherwise the fleet with
// the cheapest offer per job, once every price is known, is the only one used
// until it cannot supply, then the next cheapest.
func (f *Fleet) Combine(others []wings.Provisioner, mix bool) (wings.Provisioner, error) {
	fleets := []*Fleet{f}
	for _, o := range others {
		g, ok := o.(*Fleet)
		if !ok {
			return nil, fmt.Errorf("wings: %T cannot be combined with cloud fleets", o)
		}
		fleets = append(fleets, g)
	}
	if !mix {
		return &picked{fleets: fleets}, nil
	}
	opts := f.s.opts
	var offers []Offer
	for _, g := range fleets {
		opts.BootTimeout = max(opts.BootTimeout, g.s.opts.BootTimeout)
		for _, e := range g.entries {
			offers = append(offers, e.o)
		}
	}
	return New(offers, opts), nil
}

// picked is fleets tried one at a time, cheapest first, the order fixed by the
// first provision.
type picked struct {
	fleets []*Fleet

	once  sync.Once
	order []*Fleet
}

var (
	_ wings.Reattacher = (*picked)(nil)
	_ wings.Releaser   = (*picked)(nil)
	_ wings.JobSized   = (*picked)(nil)
	_ wings.Kinded     = (*picked)(nil)
)

func (p *picked) SizeJobs(slots func(wings.MachineSize) int) {
	for _, f := range p.fleets {
		f.SizeJobs(slots)
	}
}

func (p *picked) Kinds() []wings.Kind {
	var out []wings.Kind
	for _, f := range p.fleets {
		out = append(out, f.Kinds()...)
	}
	return out
}

func (p *picked) RankBy(r wings.Ranking) {
	for _, f := range p.fleets {
		f.RankBy(r)
	}
}

func (p *picked) String() string { return fmt.Sprintf("the cheapest of %d clouds", len(p.fleets)) }

func (p *picked) Provision(ctx context.Context, leases []string) ([]wings.Machine, error) {
	p.once.Do(func() { p.order = p.rank(ctx) })
	specs := make([]wings.ProvisionerSpec, len(p.order))
	for i, f := range p.order {
		specs[i] = wings.ProvisionerSpec{Provisioner: f}
	}
	return wings.Provisioners(specs...).Provision(ctx, leases)
}

// Reattach asks every fleet: a machine of the last run may be on any.
func (p *picked) Reattach(ctx context.Context, leases []string) ([]wings.Machine, error) {
	return p.all().(wings.Reattacher).Reattach(ctx, leases)
}

// Release asks every fleet, as Reattach does.
func (p *picked) Release(ctx context.Context, leases []string) error {
	return p.all().(wings.Releaser).Release(ctx, leases)
}

func (p *picked) all() wings.Provisioner {
	specs := make([]wings.ProvisionerSpec, len(p.fleets))
	for i, f := range p.fleets {
		specs[i] = wings.ProvisionerSpec{Provisioner: f}
	}
	return wings.Provisioners(specs...)
}

// rank orders the fleets by their cheapest offer per job, waiting up to
// priceWait for prices; one with nothing priced goes last.
func (p *picked) rank(ctx context.Context) []*Fleet {
	best := map[*Fleet]float64{}
	for _, f := range p.fleets {
		f.refreshPrices(ctx)
	}
	for _, f := range p.fleets {
		f.awaitPrices(ctx)
		if order := f.order(); len(order) > 0 {
			best[f] = order[0].perJob(f.s.slotsFunc())
		}
	}
	order := slices.Clone(p.fleets)
	slices.SortStableFunc(order, func(a, b *Fleet) int {
		pa, pb := best[a], best[b]
		if (pa == 0) != (pb == 0) {
			return cmp.Compare(pb, pa)
		}
		return cmp.Compare(pa, pb)
	})
	if len(order) > 0 {
		order[0].s.opts.Logger.Info("wings: clouds ranked by their cheapest machine per job", "first", order[0].String())
	}
	return order
}
