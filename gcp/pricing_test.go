package gcp

import (
	"math"
	"testing"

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
