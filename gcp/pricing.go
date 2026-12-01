package gcp

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	compute "cloud.google.com/go/compute/apiv1"
	"cloud.google.com/go/compute/apiv1/computepb"
	"github.com/ligustah/wings"
	"google.golang.org/api/cloudbilling/v1"
	"google.golang.org/api/option"
)

// computeEngineService is Compute Engine's id in the Cloud Billing Catalog.
const computeEngineService = "services/6F81-5844-456A"

// rates is what a machine family's vCPU and GiB of memory cost per hour.
type rates struct{ core, ram float64 }

// catalog is the Compute Engine price list, read once per process: it lists
// thousands of SKUs and changes at most monthly.
var catalog struct {
	once sync.Once
	skus []*cloudbilling.Sku
	err  error
}

func computeSkus(ctx context.Context, opts []option.ClientOption) ([]*cloudbilling.Sku, error) {
	catalog.once.Do(func() {
		svc, err := cloudbilling.NewService(ctx, opts...)
		if err != nil {
			catalog.err = err
			return
		}
		catalog.err = svc.Services.Skus.List(computeEngineService).Pages(ctx, func(page *cloudbilling.ListSkusResponse) error {
			catalog.skus = append(catalog.skus, page.Skus...)
			return nil
		})
	})
	return catalog.skus, catalog.err
}

// familyRates finds the on-demand or Spot rates of a machine family ("E2",
// "N2D", "C3") in a region among skus. ok is false unless both were found.
func familyRates(skus []*cloudbilling.Sku, family, region string, spot bool) (r rates, ok bool) {
	usage := "OnDemand"
	if spot {
		usage = "Preemptible"
	}
	var haveCore, haveRAM bool
	for _, s := range skus {
		if s.Category == nil || s.Category.ResourceFamily != "Compute" || s.Category.UsageType != usage ||
			len(s.PricingInfo) == 0 || !regionIn(s.ServiceRegions, region) {
			continue
		}
		d := strings.TrimPrefix(s.Description, "Spot Preemptible ")
		if !strings.HasPrefix(d, family+" ") || strings.Contains(d, "Custom") ||
			strings.Contains(d, "Sole Tenancy") || strings.Contains(d, "Extended") {
			continue
		}
		price, unit := unitPrice(s.PricingInfo[0])
		switch {
		case strings.Contains(d, "Instance Core running in") && unit == "h":
			r.core, haveCore = price, true
		case strings.Contains(d, "Instance Ram running in") && unit == "GiBy.h":
			r.ram, haveRAM = price, true
		}
	}
	return r, haveCore && haveRAM
}

func regionIn(regions []string, region string) bool {
	for _, r := range regions {
		if r == region {
			return true
		}
	}
	return false
}

// unitPrice is the price of one usage unit at the highest tier, in the
// catalog's currency (US dollars unless the account bills otherwise).
func unitPrice(info *cloudbilling.PricingInfo) (float64, string) {
	e := info.PricingExpression
	if e == nil || len(e.TieredRates) == 0 || e.TieredRates[len(e.TieredRates)-1].UnitPrice == nil {
		return 0, ""
	}
	m := e.TieredRates[len(e.TieredRates)-1].UnitPrice
	return float64(m.Units) + float64(m.Nanos)/1e9, e.UsageUnit
}

// regionOf is the region a zone is in: "europe-west1" of "europe-west1-b".
func regionOf(zone string) string {
	if i := strings.LastIndex(zone, "-"); i > 0 {
		return zone[:i]
	}
	return zone
}

// hourlyPrice is what one instance of cfg costs per hour: its vCPUs and memory
// at its family's rates in its region. Zero, with the reason, when the catalog
// or the machine type cannot be read or the family is not listed.
func hourlyPrice(ctx context.Context, cfg Config) (perHour float64, cpus int32, err error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	types, err := compute.NewMachineTypesRESTClient(ctx, cfg.ClientOptions...)
	if err != nil {
		return 0, 0, err
	}
	defer types.Close()
	mt, err := types.Get(ctx, &computepb.GetMachineTypeRequest{Project: cfg.Project, Zone: cfg.Zone, MachineType: cfg.MachineType})
	if err != nil {
		return 0, 0, fmt.Errorf("machine type %s: %w", cfg.MachineType, err)
	}
	skus, err := computeSkus(context.WithoutCancel(ctx), cfg.ClientOptions)
	if err != nil {
		return 0, 0, fmt.Errorf("billing catalog: %w", err)
	}
	family := strings.ToUpper(strings.SplitN(cfg.MachineType, "-", 2)[0])
	r, ok := familyRates(skus, family, regionOf(cfg.Zone), cfg.Preemptible)
	if !ok {
		return 0, 0, fmt.Errorf("no %s prices for %s in the billing catalog", family, regionOf(cfg.Zone))
	}
	return float64(mt.GetGuestCpus())*r.core + float64(mt.GetMemoryMb())/1024*r.ram, mt.GetGuestCpus(), nil
}

// lookUpPrice starts reading what this provisioner's machines cost, once and in
// the background, so a create does not wait on the catalog. Failure is logged
// once and leaves the price unknown.
func (p *gcpProvisioner) lookUpPrice(ctx context.Context) {
	p.priceOnce.Do(func() {
		go func() {
			perHour, cpus, err := hourlyPrice(context.WithoutCancel(ctx), p.cfg)
			if err != nil {
				p.cfg.Logger.Info("wings: machines will be placed without their price", "type", p.cfg.MachineType, "zone", p.cfg.Zone, "err", err)
			} else {
				p.perHour.Store(math.Float64bits(perHour))
				p.cpus.Store(cpus) // last: perJob takes a known cpus to mean a known price
			}
			p.priced.Store(true)
			p.logPrice()
		}()
	})
}

// logPrice says what a job costs on this provisioner's machines, once both the
// price and how many jobs a machine runs are known.
func (p *gcpProvisioner) logPrice() {
	if p.group != nil {
		p.group.logPrices()
		return
	}
	if p.slots == nil || p.slots.Load() == nil || p.cpus.Load() <= 0 {
		return
	}
	p.priceLogged.Do(func() { p.logPriceLine(*p.slots.Load()) })
}

func (p *gcpProvisioner) logPriceLine(slots func(cpus, cores int) int) {
	jobs := max(1, slots(int(p.cpus.Load()), p.cores()))
	perHour := math.Float64frombits(p.perHour.Load())
	p.cfg.Logger.Info("wings: machine price", "type", p.cfg.MachineType, "zone", p.cfg.Zone, "spot", p.cfg.Preemptible,
		"usd_per_job_hour", fmt.Sprintf("%.4f", perHour/float64(jobs)), "jobs", jobs,
		"usd_per_hour", fmt.Sprintf("%.4f", perHour))
}

// perJob is what one job's slot on its machines costs per hour, given how many
// jobs a machine of so many vCPUs and cores runs (one per vCPU when slots is
// nil); zero until known.
func (p *gcpProvisioner) perJob(slots func(cpus, cores int) int) float64 {
	n := int(p.cpus.Load())
	if n <= 0 {
		return 0
	}
	jobs := n
	if slots != nil {
		jobs = max(1, slots(n, p.cores()))
	}
	return math.Float64frombits(p.perHour.Load()) / float64(jobs)
}

// HourlyPrice implements [wings.Priced]: the price looked up for its
// provisioner's machines, zero until known.
func (m *gcpMachine) HourlyPrice() float64 { return math.Float64frombits(m.prov.perHour.Load()) }

var _ wings.Priced = (*gcpMachine)(nil)
