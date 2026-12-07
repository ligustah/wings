package wings

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
)

// ProvisionerSpec is one provisioner in a priority chain, optionally capped at
// Cap machines (0 means no limit).
type ProvisionerSpec struct {
	Provisioner Provisioner
	Cap         int
}

// Provisioners chains provisioners in priority order: each takes up to its cap of
// the leases, the next takes what remains, and a provisioner that fails or comes
// up short spills its leases to the one after it. The result is itself a
// [Reattacher], asking every chained provisioner to recover its own machines, and
// a [Releaser] if all of them are.
//
//	wings.Remote(wings.Provisioners(
//		wings.ProvisionerSpec{Provisioner: gcp.New(cfg), Cap: 8},
//		wings.ProvisionerSpec{Provisioner: aws.New(cfg)},
//	))
func Provisioners(specs ...ProvisionerSpec) Provisioner {
	c := &chain{specs: specs}
	for _, s := range specs {
		if _, ok := s.Provisioner.(Releaser); !ok {
			return c
		}
	}
	return releasingChain{c}
}

type chain struct{ specs []ProvisionerSpec }

var (
	_ Reattacher = (*chain)(nil)
	_ Reattacher = releasingChain{}
	_ Releaser   = releasingChain{}
)

func (c *chain) Provision(ctx context.Context, leases []string) ([]Machine, error) {
	remaining := leases
	var got []Machine
	var spills []error

	for _, spec := range c.specs {
		if len(remaining) == 0 {
			break
		}
		offer := remaining
		if spec.Cap > 0 && spec.Cap < len(offer) {
			offer = offer[:spec.Cap]
		}

		machines, err := spec.Provisioner.Provision(ctx, offer)
		if err != nil {
			// What it could not supply spills to the next provisioner rather than
			// failing the run; the cause is kept so a run that spills to the end can
			// report why.
			spills = append(spills, fmt.Errorf("%s: %w", describe(spec.Provisioner), err))
			slog.Warn("wings: a provisioner could not supply all its machines; trying the next",
				"provisioner", describe(spec.Provisioner), "machines", len(offer), "got", len(machines), "err", err)
		}
		got = append(got, machines...)

		done := make(map[string]bool, len(machines))
		for _, m := range machines {
			done[m.ID()] = true
		}
		remaining = filterOut(remaining, done)
	}

	if len(remaining) > 0 {
		err := fmt.Errorf("wings: no provisioner could supply %d of %d machines", len(remaining), len(leases))
		return got, errors.Join(append([]error{err}, spills...)...)
	}
	return got, nil
}

func (c *chain) Reattach(ctx context.Context, leases []string) ([]Machine, error) {
	var found []Machine
	seen := map[string]bool{}
	var errs []error
	for _, spec := range c.specs {
		re, ok := spec.Provisioner.(Reattacher)
		if !ok {
			continue
		}
		machines, err := re.Reattach(ctx, leases)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, m := range machines {
			if !seen[m.ID()] {
				seen[m.ID()] = true
				found = append(found, m)
			}
		}
	}
	if len(found) == 0 && len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return found, nil
}

// releasingChain is a chain of nothing but [Releaser]s.
type releasingChain struct{ *chain }

// Release implements [Releaser].
func (c releasingChain) Release(ctx context.Context, leases []string) error {
	errs := make([]error, len(c.specs))
	var wg sync.WaitGroup
	for i, spec := range c.specs {
		wg.Go(func() { errs[i] = spec.Provisioner.(Releaser).Release(ctx, leases) })
	}
	wg.Wait()
	return errors.Join(errs...)
}

func describe(p Provisioner) string {
	if s, ok := p.(fmt.Stringer); ok {
		return s.String()
	}
	return fmt.Sprintf("%T", p)
}

func filterOut(leases []string, done map[string]bool) []string {
	var rest []string
	for _, l := range leases {
		if !done[l] {
			rest = append(rest, l)
		}
	}
	return rest
}
