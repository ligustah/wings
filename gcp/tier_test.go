package gcp

import (
	"testing"

	"github.com/ligustah/wings/cloud"
)

// THE POINT: a worker's external IP is on Standard Tier wherever the region
// offers it, since its egress costs less, unless the config asks for Premium.
func TestWorkersAreOnStandardTierWhereOffered(t *testing.T) {
	for _, tc := range []struct {
		zone, asked, want string
	}{
		{"europe-west1-b", "", "STANDARD"},
		{"europe-west4-a", "", "STANDARD"},
		{"mars-north1-a", "", "PREMIUM"},
		{"europe-west1-b", "PREMIUM", "PREMIUM"},
	} {
		o := &offer{cfg: Config{Project: "p", Zone: tc.zone, NetworkTier: tc.asked}.withDefaults()}
		got := o.spec("w", cloud.Access{User: "wings", AuthorizedKey: "k"}).GetNetworkInterfaces()[0].GetAccessConfigs()[0].GetNetworkTier()
		if got != tc.want {
			t.Errorf("zone %s asking %q: tier %q, want %q", tc.zone, tc.asked, got, tc.want)
		}
	}
}

// THE POINT: -gcp.network-tier takes either tier in any case and refuses
// anything else.
func TestTheNetworkTierFlagIsChecked(t *testing.T) {
	if got, ok := networkTier("premium"); !ok || got != "PREMIUM" {
		t.Fatalf("premium read as %q, %v", got, ok)
	}
	if _, ok := networkTier("gold"); ok {
		t.Fatal("an unknown tier was accepted")
	}
}
