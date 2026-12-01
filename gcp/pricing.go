package gcp

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	compute "cloud.google.com/go/compute/apiv1"
	"cloud.google.com/go/compute/apiv1/computepb"
	"github.com/ligustah/wings/cloud"
	"google.golang.org/api/cloudbilling/v1"
	"google.golang.org/api/option"
)

// computeEngineService is Compute Engine's id in the Cloud Billing Catalog.
const computeEngineService = "services/6F81-5844-456A"

// rates is what a machine family's vCPU and GiB of memory cost per hour.
type rates struct{ core, ram float64 }

// priceValidity is how long a price read from the catalog holds: it lists
// thousands of SKUs, and Spot and on-demand prices change at most monthly.
const priceValidity = 24 * time.Hour

// catalog is the Compute Engine price list, shared by every offer and read
// again once it is priceValidity old.
var catalog struct {
	mu   sync.Mutex
	at   time.Time
	skus []*cloudbilling.Sku
}

func computeSkus(ctx context.Context, opts []option.ClientOption) ([]*cloudbilling.Sku, error) {
	catalog.mu.Lock()
	defer catalog.mu.Unlock()
	if catalog.skus != nil && time.Since(catalog.at) < priceValidity {
		return catalog.skus, nil
	}
	svc, err := cloudbilling.NewService(ctx, opts...)
	if err != nil {
		return nil, err
	}
	var skus []*cloudbilling.Sku
	if err := svc.Services.Skus.List(computeEngineService).Pages(ctx, func(page *cloudbilling.ListSkusResponse) error {
		skus = append(skus, page.Skus...)
		return nil
	}); err != nil {
		return nil, err
	}
	catalog.skus, catalog.at = skus, time.Now()
	return skus, nil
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
func hourlyPrice(ctx context.Context, cfg Config) (perHour float64, cpus int32, memGB float64, err error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	types, err := compute.NewMachineTypesRESTClient(ctx, cfg.ClientOptions...)
	if err != nil {
		return 0, 0, 0, err
	}
	defer types.Close()
	mt, err := types.Get(ctx, &computepb.GetMachineTypeRequest{Project: cfg.Project, Zone: cfg.Zone, MachineType: cfg.MachineType})
	if isNotFound(err) {
		return 0, 0, 0, fmt.Errorf("machine type %s: %w", cfg.MachineType, cloud.ErrNotOffered)
	}
	if err != nil {
		return 0, 0, 0, fmt.Errorf("machine type %s: %w", cfg.MachineType, err)
	}
	skus, err := computeSkus(context.WithoutCancel(ctx), cfg.ClientOptions)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("billing catalog: %w", err)
	}
	family := strings.ToUpper(strings.SplitN(cfg.MachineType, "-", 2)[0])
	r, ok := familyRates(skus, family, regionOf(cfg.Zone), cfg.Preemptible)
	if !ok {
		return 0, 0, 0, fmt.Errorf("no %s prices for %s in the billing catalog", family, regionOf(cfg.Zone))
	}
	memGB = float64(mt.GetMemoryMb()) / 1024
	return float64(mt.GetGuestCpus())*r.core + memGB*r.ram, mt.GetGuestCpus(), memGB, nil
}
