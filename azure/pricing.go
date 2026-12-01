package azure

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/compute/armcompute/v9"
	"github.com/ligustah/wings/cloud"
)

// priceValidity is how long a price holds: Azure moves Spot prices at most
// monthly, and list prices less often.
const priceValidity = 24 * time.Hour

// retailPrices is Azure's public price list, which needs no credentials.
var retailPrices = "https://prices.azure.com/api/retail/prices"

// Price is the size's vCPUs, cores and memory from the subscription's SKU list,
// and its Spot or pay-as-you-go Linux price in the location from the public
// price list. A size the location, the zone or the subscription lacks is not
// offered.
func (o *offer) Price(ctx context.Context) (cloud.Price, error) {
	a, err := o.api.clients()
	if err != nil {
		return cloud.Price{}, err
	}
	sku, err := a.size(ctx, o.cfg.VMSize)
	if err != nil {
		return cloud.Price{}, err
	}
	if why := unavailable(sku, o.cfg.Location, o.cfg.Zone); why != "" {
		return cloud.Price{}, fmt.Errorf("%s %s: %w", o.cfg.VMSize, why, cloud.ErrNotOffered)
	}
	p := cloud.Price{Spot: o.cfg.Spot, ValidFor: priceValidity}
	caps := map[string]float64{}
	for _, c := range sku.Capabilities {
		if v, err := strconv.ParseFloat(deref(c.Value, ""), 64); err == nil {
			caps[deref(c.Name, "")] = v
		}
	}
	p.CPUs, p.MemoryGB = int(caps["vCPUs"]), caps["MemoryGB"]
	p.Cores = p.CPUs
	if perCore := caps["vCPUsPerCore"]; perCore > 1 {
		p.Cores = int(float64(p.CPUs) / perCore)
	}
	p.PerHour, err = a.retailPrice(ctx, o.cfg.Location, o.cfg.VMSize, o.cfg.Spot)
	return p, err
}

// size is the SKU called name in the location, from a list read at most once
// a day.
func (a *api) size(ctx context.Context, name string) (*armcompute.ResourceSKU, error) {
	a.sizesMu.Lock()
	defer a.sizesMu.Unlock()
	if a.sizes == nil || time.Since(a.sizesAt) >= priceValidity {
		sizes := map[string]*armcompute.ResourceSKU{}
		pager := a.skus.NewListPager(&armcompute.ResourceSKUsClientListOptions{Filter: to.Ptr("location eq '" + a.cfg.Location + "'")})
		for pager.More() {
			page, err := pager.NextPage(ctx)
			if err != nil {
				return nil, fmt.Errorf("VM sizes: %w", err)
			}
			for _, s := range page.Value {
				if deref(s.ResourceType, "") == "virtualMachines" {
					sizes[deref(s.Name, "")] = s
				}
			}
		}
		a.sizes, a.sizesAt = sizes, time.Now()
	}
	s, ok := a.sizes[name]
	if !ok {
		return nil, fmt.Errorf("%s is not sold in %s: %w", name, a.cfg.Location, cloud.ErrNotOffered)
	}
	return s, nil
}

// unavailable says why sku cannot be had in the location's zone, or "".
func unavailable(sku *armcompute.ResourceSKU, location, zone string) string {
	for _, r := range sku.Restrictions {
		if r.Type == nil {
			continue
		}
		switch *r.Type {
		case armcompute.ResourceSKURestrictionsTypeLocation:
			return "is restricted for this subscription in " + location
		case armcompute.ResourceSKURestrictionsTypeZone:
			if zone != "" && r.RestrictionInfo != nil && slices.ContainsFunc(r.RestrictionInfo.Zones, func(z *string) bool { return deref(z, "") == zone }) {
				return "is restricted for this subscription in zone " + zone
			}
		}
	}
	if zone == "" {
		return ""
	}
	for _, l := range sku.LocationInfo {
		if slices.ContainsFunc(l.Zones, func(z *string) bool { return deref(z, "") == zone }) {
			return ""
		}
	}
	return "is not sold in zone " + zone
}

type retailItem struct {
	RetailPrice        float64 `json:"retailPrice"`
	SKUName            string  `json:"skuName"`
	ProductName        string  `json:"productName"`
	Type               string  `json:"type"`
	UnitOfMeasure      string  `json:"unitOfMeasure"`
	EffectiveStartDate string  `json:"effectiveStartDate"`
}

// retailPrice is the hourly Linux price of size in location, Spot or
// pay-as-you-go, as it stands now.
func (a *api) retailPrice(ctx context.Context, location, size string, spot bool) (float64, error) {
	filter := fmt.Sprintf("serviceName eq 'Virtual Machines' and armRegionName eq '%s' and armSkuName eq '%s' and priceType eq 'Consumption'", location, size)
	next := retailPrices + "?$filter=" + url.QueryEscape(filter)
	var items []retailItem
	for next != "" {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, next, nil)
		if err != nil {
			return 0, err
		}
		resp, err := a.pricing.Do(req)
		if err != nil {
			return 0, fmt.Errorf("price list: %w", err)
		}
		var page struct {
			Items        []retailItem `json:"Items"`
			NextPageLink string       `json:"NextPageLink"`
		}
		err = json.NewDecoder(resp.Body).Decode(&page)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return 0, fmt.Errorf("price list: %s", resp.Status)
		}
		if err != nil {
			return 0, fmt.Errorf("price list: %w", err)
		}
		items, next = append(items, page.Items...), page.NextPageLink
	}
	return currentPrice(items, spot, time.Now())
}

// currentPrice picks the Linux hourly price of the kind asked for that took
// effect last, by now.
func currentPrice(items []retailItem, spot bool, now time.Time) (float64, error) {
	var best *retailItem
	var bestAt time.Time
	for i, it := range items {
		isSpot := strings.HasSuffix(it.SKUName, " Spot")
		if it.Type != "Consumption" || it.UnitOfMeasure != "1 Hour" || strings.Contains(it.ProductName, "Windows") ||
			strings.HasSuffix(it.SKUName, " Low Priority") || isSpot != spot {
			continue
		}
		at, err := time.Parse(time.RFC3339, it.EffectiveStartDate)
		if err != nil || at.After(now) {
			continue
		}
		if best == nil || at.After(bestAt) {
			best, bestAt = &items[i], at
		}
	}
	if best == nil {
		return 0, fmt.Errorf("no Linux price listed: %w", cloud.ErrNotOffered)
	}
	return best.RetailPrice, nil
}
