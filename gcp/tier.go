package gcp

import "strings"

// Network tiers of an instance's external IP.
const (
	tierStandard = "STANDARD"
	tierPremium  = "PREMIUM"
)

// standardTierRegions are the regions Google lists as offering Standard Tier.
// A region missing here falls back to Premium, which costs more but works.
var standardTierRegions = map[string]bool{
	"africa-south1": true,
	"asia-east1":    true, "asia-east2": true,
	"asia-northeast1": true, "asia-northeast2": true, "asia-northeast3": true,
	"asia-south1": true, "asia-south2": true,
	"asia-southeast1": true, "asia-southeast2": true, "asia-southeast3": true, "asia-southeast4": true,
	"australia-southeast1": true, "australia-southeast2": true,
	"europe-central2": true, "europe-north1": true, "europe-north2": true, "europe-southwest1": true,
	"europe-west1": true, "europe-west2": true, "europe-west3": true, "europe-west4": true,
	"europe-west6": true, "europe-west8": true, "europe-west9": true, "europe-west10": true, "europe-west12": true,
	"me-central1": true, "me-central2": true, "me-west1": true,
	"northamerica-northeast1": true, "northamerica-northeast2": true, "northamerica-south1": true,
	"southamerica-east1": true, "southamerica-west1": true,
	"us-central1": true, "us-east1": true, "us-east4": true, "us-east5": true, "us-south1": true,
	"us-west1": true, "us-west2": true, "us-west3": true, "us-west4": true, "us-west8": true,
}

func defaultNetworkTier(zone string) string {
	if standardTierRegions[regionOf(zone)] {
		return tierStandard
	}
	return tierPremium
}

// networkTier reads a tier as the flag takes it, in any case; empty is the
// default.
func networkTier(s string) (string, bool) {
	switch t := strings.ToUpper(s); t {
	case "", tierStandard, tierPremium:
		return t, true
	}
	return "", false
}
