package aws

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/pricing"
	pricingtypes "github.com/aws/aws-sdk-go-v2/service/pricing/types"
	"github.com/aws/smithy-go"
	"github.com/ligustah/wings/cloud"
)

// Price is the instance type's size from EC2, and its Spot price in the
// offer's zone now or its on-demand price in the region.
func (o *offer) Price(ctx context.Context) (cloud.Price, error) {
	a, err := o.api.clients(ctx)
	if err != nil {
		return cloud.Price{}, err
	}
	types, err := a.ec2.DescribeInstanceTypes(ctx, &ec2.DescribeInstanceTypesInput{
		InstanceTypes: []ec2types.InstanceType{ec2types.InstanceType(o.cfg.InstanceType)},
	})
	var api smithy.APIError
	if errors.As(err, &api) && api.ErrorCode() == "InvalidInstanceType" ||
		err == nil && (len(types.InstanceTypes) == 0 || types.InstanceTypes[0].VCpuInfo == nil) {
		return cloud.Price{}, fmt.Errorf("instance type %s in %s: %w", o.cfg.InstanceType, o.cfg.Region, cloud.ErrNotOffered)
	}
	if err != nil {
		return cloud.Price{}, fmt.Errorf("instance type %s: %w", o.cfg.InstanceType, err)
	}
	v := types.InstanceTypes[0].VCpuInfo
	p := cloud.Price{CPUs: int(awssdk.ToInt32(v.DefaultVCpus)), Cores: int(awssdk.ToInt32(v.DefaultCores)), Spot: o.cfg.Spot}
	if m := types.InstanceTypes[0].MemoryInfo; m != nil {
		p.MemoryGB = float64(awssdk.ToInt64(m.SizeInMiB)) / 1024
	}
	if p.Cores == 0 {
		p.Cores = p.CPUs
	}

	if o.cfg.Spot {
		var zone string
		if _, zone, err = o.place(ctx); err != nil {
			return cloud.Price{}, err
		}
		p.PerHour, err = o.spotPrice(ctx, zone)
		p.ValidFor = spotPriceValidity
	} else {
		p.PerHour, err = o.onDemandPrice(ctx)
		p.ValidFor = onDemandPriceValidity
	}
	return p, err
}

// Spot prices drift through the day; list prices change rarely.
const (
	spotPriceValidity     = time.Hour
	onDemandPriceValidity = 24 * time.Hour
)

func (o *offer) spotPrice(ctx context.Context, zone string) (float64, error) {
	out, err := o.api.ec2.DescribeSpotPriceHistory(ctx, &ec2.DescribeSpotPriceHistoryInput{
		InstanceTypes:       []ec2types.InstanceType{ec2types.InstanceType(o.cfg.InstanceType)},
		ProductDescriptions: []string{"Linux/UNIX"},
		AvailabilityZone:    awssdk.String(zone),
		StartTime:           awssdk.Time(time.Now()),
	})
	if err != nil {
		return 0, fmt.Errorf("spot price history: %w", err)
	}
	return latestSpotPrice(out.SpotPriceHistory)
}

func latestSpotPrice(history []ec2types.SpotPrice) (float64, error) {
	var latest *ec2types.SpotPrice
	for i, h := range history {
		if latest == nil || awssdk.ToTime(h.Timestamp).After(awssdk.ToTime(latest.Timestamp)) {
			latest = &history[i]
		}
	}
	if latest == nil {
		return 0, fmt.Errorf("no spot price listed: %w", cloud.ErrNotOffered)
	}
	return strconv.ParseFloat(awssdk.ToString(latest.SpotPrice), 64)
}

func (o *offer) onDemandPrice(ctx context.Context) (float64, error) {
	term := func(field, value string) pricingtypes.Filter {
		return pricingtypes.Filter{Field: awssdk.String(field), Type: pricingtypes.FilterTypeTermMatch, Value: awssdk.String(value)}
	}
	out, err := o.api.pricing.GetProducts(ctx, &pricing.GetProductsInput{
		ServiceCode: awssdk.String("AmazonEC2"),
		Filters: []pricingtypes.Filter{
			term("instanceType", o.cfg.InstanceType),
			term("regionCode", o.cfg.Region),
			term("operatingSystem", "Linux"),
			term("tenancy", "Shared"),
			term("preInstalledSw", "NA"),
			term("capacitystatus", "Used"),
			term("licenseModel", "No License required"),
		},
		MaxResults: awssdk.Int32(10),
	})
	if err != nil {
		return 0, fmt.Errorf("price list: %w", err)
	}
	return onDemandUSD(out.PriceList)
}

// onDemandUSD is the hourly on-demand price among Price List API products.
func onDemandUSD(products []string) (float64, error) {
	for _, raw := range products {
		var p struct {
			Terms struct {
				OnDemand map[string]struct {
					PriceDimensions map[string]struct {
						Unit         string            `json:"unit"`
						PricePerUnit map[string]string `json:"pricePerUnit"`
					} `json:"priceDimensions"`
				} `json:"OnDemand"`
			} `json:"terms"`
		}
		if err := json.Unmarshal([]byte(raw), &p); err != nil {
			return 0, fmt.Errorf("price list product: %w", err)
		}
		for _, t := range p.Terms.OnDemand {
			for _, d := range t.PriceDimensions {
				if d.Unit != "Hrs" {
					continue
				}
				if usd, err := strconv.ParseFloat(d.PricePerUnit["USD"], 64); err == nil && usd > 0 {
					return usd, nil
				}
			}
		}
	}
	return 0, errors.New("no on-demand price listed")
}
