package gcp

import (
	"bytes"
	"log/slog"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/api/cloudbilling/v1"
)

func sku(desc, group, usage, unit string, regions []string, units int64, nanos int64) *cloudbilling.Sku {
	return &cloudbilling.Sku{
		Description:    desc,
		Category:       &cloudbilling.Category{ResourceFamily: "Compute", ResourceGroup: group, UsageType: usage},
		ServiceRegions: regions,
		PricingInfo: []*cloudbilling.PricingInfo{{PricingExpression: &cloudbilling.PricingExpression{
			UsageUnit:   unit,
			TieredRates: []*cloudbilling.TierRate{{UnitPrice: &cloudbilling.Money{Units: units, Nanos: nanos}}},
		}}},
	}
}

// THE POINT: a family's rates are its own core and RAM SKUs, in the region and
// for the kind of instance asked for — not a neighbouring family's, a custom
// shape's, or another region's.
func TestFamilyRatesPickTheMatchingSkus(t *testing.T) {
	bel := []string{"europe-west1"}
	skus := []*cloudbilling.Sku{
		sku("E2 Instance Core running in Belgium", "CPU", "OnDemand", "h", bel, 0, 21_850_000),
		sku("E2 Instance Ram running in Belgium", "RAM", "OnDemand", "GiBy.h", bel, 0, 2_929_000),
		sku("Spot Preemptible E2 Instance Core running in Belgium", "CPU", "Preemptible", "h", bel, 0, 6_555_000),
		sku("Spot Preemptible E2 Instance Ram running in Belgium", "RAM", "Preemptible", "GiBy.h", bel, 0, 879_000),
		sku("E2 Instance Core running in Americas", "CPU", "OnDemand", "h", []string{"us-central1"}, 0, 1),
		sku("N2D AMD Instance Core running in Belgium", "CPU", "OnDemand", "h", bel, 0, 2),
		sku("E2 Custom Instance Core running in Belgium", "CPU", "OnDemand", "h", bel, 0, 3),
		sku("E2 Sole Tenancy Instance Core running in Belgium", "CPU", "OnDemand", "h", bel, 0, 4),
	}

	r, ok := familyRates(skus, "E2", "europe-west1", false)
	if !ok || !near(r.core, 0.02185) || !near(r.ram, 0.002929) {
		t.Fatalf("on-demand E2: %+v %v", r, ok)
	}
	r, ok = familyRates(skus, "E2", "europe-west1", true)
	if !ok || !near(r.core, 0.006555) || !near(r.ram, 0.000879) {
		t.Fatalf("spot E2: %+v %v", r, ok)
	}
	if _, ok := familyRates(skus, "N2D", "europe-west1", false); ok {
		t.Fatal("N2D has no RAM SKU listed, so no price")
	}
	if _, ok := familyRates(skus, "E2", "asia-east1", false); ok {
		t.Fatal("no E2 SKUs in asia-east1, so no price")
	}
	if got := regionOf("europe-west1-b"); got != "europe-west1" {
		t.Fatalf("regionOf = %q", got)
	}
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func pricedProvisioner(machineType string, perHour float64, cpus int32) *gcpProvisioner {
	p := &gcpProvisioner{cfg: Config{MachineType: machineType}}
	if cpus > 0 {
		p.perHour.Store(math.Float64bits(perHour))
		p.cpus.Store(cpus)
	}
	return p
}

// THE POINT: machine types are launched cheapest per vCPU first once every
// price is known, and in the order given until then.
func TestFallbacksLaunchTheCheapestPerJobFirst(t *testing.T) {
	big := pricedProvisioner("n2-standard-8", 0.40, 8)    // $0.050 a vCPU
	cheap := pricedProvisioner("t2d-standard-4", 0.16, 4) // $0.040 a vCPU
	small := pricedProvisioner("e2-standard-2", 0.10, 2)  // $0.050 a vCPU
	c := &cheapestFirst{ps: []*gcpProvisioner{big, small, cheap}}
	if got := names(c.order()); got != "t2d-standard-4 n2-standard-8 e2-standard-2" {
		t.Fatalf("order %s", got)
	}

	// Three vCPUs a job: each type runs one job, the 8-vCPU type two, so the
	// 2-vCPU type is cheapest at $0.10 a job, then $0.16, then $0.20.
	c.SizeJobs(func(cpus, cores int) int { return cpus / 3 })
	if got := names(c.order()); got != "e2-standard-2 t2d-standard-4 n2-standard-8" {
		t.Fatalf("three vCPUs a job, order %s", got)
	}
	// Four jobs a machine whatever its size: the cheapest machine is the
	// cheapest job.
	c.SizeJobs(func(int, int) int { return 4 })
	if got := names(c.order()); got != "e2-standard-2 t2d-standard-4 n2-standard-8" {
		t.Fatalf("four jobs a machine, order %s", got)
	}

	unknown := pricedProvisioner("c3-standard-4", 0, 0)
	c = &cheapestFirst{ps: []*gcpProvisioner{big, unknown, cheap}}
	if got := names(c.order()); got != "n2-standard-8 c3-standard-4 t2d-standard-4" {
		t.Fatalf("with a price unknown, order %s; want as given", got)
	}
}

// THE POINT: the price logged is what a job costs as the cluster sizes jobs,
// said once both that and the machine's price are known, in whichever order.
func TestThePriceLoggedIsPerJob(t *testing.T) {
	var buf bytes.Buffer
	p := pricedProvisioner("c2d-highcpu-8", 0, 0)
	p.cfg.Logger = slog.New(slog.NewTextHandler(&buf, nil))
	p.slots = new(atomic.Pointer[func(cpus, cores int) int])

	p.SizeJobs(func(cpus, cores int) int { return cpus / 2 })
	if buf.Len() != 0 {
		t.Fatalf("logged before the price was known: %s", buf.String())
	}
	p.perHour.Store(math.Float64bits(0.0483))
	p.cpus.Store(8)
	p.logPrice()
	p.logPrice()
	if got := buf.String(); strings.Count(got, "machine price") != 1 || !strings.Contains(got, "usd_per_job_hour=0.0121 jobs=4 usd_per_hour=0.0483") {
		t.Fatalf("logged %q", got)
	}
}

// THE POINT: fallback machine types' prices are logged together, cheapest per
// job first, once every lookup is over; one that found no price is left out.
func TestFallbackPricesAreLoggedCheapestPerJobFirst(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	c := &cheapestFirst{ps: []*gcpProvisioner{
		pricedProvisioner("n2d-highcpu-8", 0.1647, 8),
		pricedProvisioner("c2d-highcpu-8", 0.0483, 8),
		pricedProvisioner("e2-highcpu-8", 0, 0), // its lookup failed
		pricedProvisioner("c3d-highcpu-16", 0.1939, 16),
	}}
	for _, p := range c.ps {
		p.cfg.Logger, p.slots, p.group = logger, &c.slots, c
	}
	c.SizeJobs(func(cpus, cores int) int { return cpus / 2 })
	for _, p := range c.ps[:3] {
		p.priced.Store(true)
		p.logPrice()
	}
	if buf.Len() != 0 {
		t.Fatalf("logged before every lookup was over: %s", buf.String())
	}
	last := c.ps[3]
	last.priced.Store(true)
	last.logPrice()
	last.logPrice()

	var order []string
	for line := range strings.Lines(buf.String()) {
		_, rest, _ := strings.Cut(line, "type=")
		order = append(order, strings.Fields(rest)[0])
	}
	if got := strings.Join(order, " "); got != "c2d-highcpu-8 c3d-highcpu-16 n2d-highcpu-8" {
		t.Fatalf("logged in order %q:\n%s", got, buf.String())
	}
}

func names(ps []*gcpProvisioner) string {
	var out []string
	for _, p := range ps {
		out = append(out, p.cfg.MachineType)
	}
	return strings.Join(out, " ")
}

// THE POINT: the first machines wait for the price lookups started at Start, so
// they are the cheapest type rather than the first listed; a lookup that never
// answers holds them up only priceWait. Seen for real: a run's first VM a c3d at
// twice the c2d's price per job, its prices arriving 8s later.
func TestTheFirstProvisionWaitsForPrices(t *testing.T) {
	listedFirst := pricedProvisioner("c3d-highcpu-8", 0, 0)
	cheaper := pricedProvisioner("c2d-highcpu-8", 0, 0)
	c := &cheapestFirst{ps: []*gcpProvisioner{listedFirst, cheaper}}
	go func() {
		time.Sleep(100 * time.Millisecond)
		for _, p := range []struct {
			p       *gcpProvisioner
			perHour float64
		}{{listedFirst, 0.0969}, {cheaper, 0.0483}} {
			p.p.perHour.Store(math.Float64bits(p.perHour))
			p.p.cpus.Store(8)
			p.p.priced.Store(true)
		}
	}()
	c.awaitPrices(t.Context())
	if got := names(c.order()); got != "c2d-highcpu-8 c3d-highcpu-8" {
		t.Fatalf("order %s once the prices are in, want the cheaper type first", got)
	}

	old := priceWait
	priceWait = 100 * time.Millisecond
	t.Cleanup(func() { priceWait = old })
	never := &cheapestFirst{ps: []*gcpProvisioner{pricedProvisioner("n2d-highcpu-8", 0, 0)}}
	start := time.Now()
	never.awaitPrices(t.Context())
	if waited := time.Since(start); waited > 5*time.Second {
		t.Fatalf("waited %s on a lookup that never answers, want about priceWait", waited)
	}
}

// THE POINT: -bench sees one kind per machine type, its zones together, and once
// benchmarks price every type a run tries the cheapest by them first, whatever
// the vCPU prices say; a type they do not cover leaves the price order alone.
func TestMachineTypesAreKindsRankedByBenchmarks(t *testing.T) {
	zone := func(p *gcpProvisioner, z string) *gcpProvisioner { p.cfg.Zone = z; return p }
	c := &cheapestFirst{ps: []*gcpProvisioner{
		zone(pricedProvisioner("c2d-highcpu-8", 0.0483, 8), "b"),
		zone(pricedProvisioner("c3d-highcpu-8", 0.0969, 8), "b"),
		zone(pricedProvisioner("c2d-highcpu-8", 0.0483, 8), "c"),
	}}
	kinds := c.Kinds()
	if len(kinds) != 2 || kinds[0].Name != "c2d-highcpu-8" || kinds[1].Name != "c3d-highcpu-8" ||
		len(kinds[0].Provisioner.(*cheapestFirst).ps) != 2 {
		t.Fatalf("kinds %+v, want c2d (two zones) then c3d", kinds)
	}

	measured := map[string]float64{"c2d-highcpu-8": 0.004, "c3d-highcpu-8": 0.003}
	c.RankBy(func(kind string) (float64, bool) { v, ok := measured[kind]; return v, ok })
	if got := names(c.order()); got != "c3d-highcpu-8 c2d-highcpu-8 c2d-highcpu-8" {
		t.Errorf("order %s, want the type benchmarks found cheaper first", got)
	}
	delete(measured, "c2d-highcpu-8")
	if got := names(c.order()); got != "c2d-highcpu-8 c2d-highcpu-8 c3d-highcpu-8" {
		t.Errorf("with c2d unmeasured, order %s; want the price order", got)
	}
}
