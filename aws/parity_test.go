package aws

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/smithy-go"
	"github.com/ligustah/wings/cloud"
)

// fakeAWS answers EC2's query API and the Price List API from one server.
func fakeAWS(t *testing.T, ec2Answers map[string]string, priceList []string) []func(*config.LoadOptions) error {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".GetProducts") {
			w.Header().Set("Content-Type", "application/x-amz-json-1.1")
			json.NewEncoder(w).Encode(map[string]any{"FormatVersion": "aws_v1", "PriceList": priceList})
			return
		}
		body, _ := io.ReadAll(r.Body)
		form, _ := url.ParseQuery(string(body))
		action := form.Get("Action")
		answer, ok := ec2Answers[action]
		if !ok {
			t.Errorf("unexpected EC2 call %s", action)
			http.Error(w, "unexpected", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/xml")
		io.WriteString(w, `<`+action+`Response xmlns="http://ec2.amazonaws.com/doc/2016-11-15/"><requestId>r</requestId>`+
			answer+`</`+action+`Response>`)
	}))
	t.Cleanup(srv.Close)
	return []func(*config.LoadOptions) error{
		config.WithBaseEndpoint(srv.URL),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("id", "secret", "")),
	}
}

const m7a = `<instanceTypeSet><item><instanceType>m7a.2xlarge</instanceType>` +
	`<vCpuInfo><defaultVCpus>8</defaultVCpus><defaultCores>8</defaultCores></vCpuInfo>` +
	`<memoryInfo><sizeInMiB>32768</sizeInMiB></memoryInfo></item></instanceTypeSet>`

// THE POINT: a Spot offer is priced at the latest Spot price in its own zone,
// an on-demand one at the region's list price, and both know their vCPUs and
// physical cores from EC2, so jobs sized by core are priced right.
func TestOffersArePricedFromEC2AndThePriceList(t *testing.T) {
	opts := fakeAWS(t, map[string]string{
		"DescribeInstanceTypes": m7a,
		"DescribeSubnets": `<subnetSet><item><subnetId>subnet-1</subnetId><vpcId>vpc-1</vpcId>` +
			`<availabilityZone>eu-north-1a</availabilityZone></item></subnetSet>`,
		"DescribeSpotPriceHistory": `<spotPriceHistorySet>` +
			`<item><instanceType>m7a.2xlarge</instanceType><productDescription>Linux/UNIX</productDescription>` +
			`<spotPrice>0.070000</spotPrice><timestamp>2026-12-01T09:00:00.000Z</timestamp><availabilityZone>eu-north-1a</availabilityZone></item>` +
			`<item><instanceType>m7a.2xlarge</instanceType><productDescription>Linux/UNIX</productDescription>` +
			`<spotPrice>0.068200</spotPrice><timestamp>2026-12-01T10:00:00.000Z</timestamp><availabilityZone>eu-north-1a</availabilityZone></item>` +
			`</spotPriceHistorySet>`,
	}, []string{`{"product":{"sku":"X"},"terms":{"OnDemand":{"X.JRTCKXETXF":{"priceDimensions":{"X.JRTCKXETXF.6YS6EN2CT7":` +
		`{"unit":"Hrs","pricePerUnit":{"USD":"0.4637000000"}}}}}}}`})

	spot := offersOf([]Config{{Region: "eu-north-1", Zone: "eu-north-1a", InstanceType: "m7a.2xlarge", Spot: true, ConfigOptions: opts}})[0]
	p, err := spot.Price(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if p != (cloud.Price{PerHour: 0.0682, CPUs: 8, Cores: 8, MemoryGB: 32, Spot: true, ValidFor: spotPriceValidity}) {
		t.Fatalf("spot price %+v, want the latest $0.0682 and 8 vCPUs on 8 cores with 32 GiB", p)
	}

	onDemand := offersOf([]Config{{Region: "eu-north-1", InstanceType: "m7a.2xlarge", ConfigOptions: opts}})[0]
	if p, err = onDemand.Price(t.Context()); err != nil {
		t.Fatal(err)
	}
	if p != (cloud.Price{PerHour: 0.4637, CPUs: 8, Cores: 8, MemoryGB: 32, ValidFor: onDemandPriceValidity}) {
		t.Fatalf("on-demand price %+v, want $0.4637", p)
	}
}

// THE POINT: a region without the instance type, or a zone with no Spot price
// for it, is reported as not offered, so the fleet never tries it.
func TestAnInstanceTypeNotSoldIsNotOffered(t *testing.T) {
	subnets := `<subnetSet><item><subnetId>subnet-1</subnetId><vpcId>vpc-1</vpcId>` +
		`<availabilityZone>eu-north-1a</availabilityZone></item></subnetSet>`
	for name, answers := range map[string]map[string]string{
		"no such type": {"DescribeInstanceTypes": `<instanceTypeSet></instanceTypeSet>`, "DescribeSubnets": subnets},
		"no spot price": {"DescribeInstanceTypes": m7a, "DescribeSubnets": subnets,
			"DescribeSpotPriceHistory": `<spotPriceHistorySet></spotPriceHistorySet>`},
	} {
		opts := fakeAWS(t, answers, nil)
		o := offersOf([]Config{{Region: "eu-north-1", Zone: "eu-north-1a", InstanceType: "m7a.2xlarge", Spot: true, ConfigOptions: opts}})[0]
		if _, err := o.Price(t.Context()); !errors.Is(err, cloud.ErrNotOffered) {
			t.Errorf("%s: %v, want not offered", name, err)
		}
	}
}

// THE POINT: a zone without the instance type is not asked again, one out of
// capacity or quota is passed over for a while, and anything else says nothing
// about the offer.
func TestLaunchFailuresAreReadAsRefusals(t *testing.T) {
	o := &offer{}
	for code, want := range map[string]time.Duration{
		"Unsupported":                  cloud.Forever,
		"InsufficientInstanceCapacity": refusedFor,
		"MaxSpotInstanceCountExceeded": refusedFor,
		"VcpuLimitExceeded":            refusedFor,
		"RequestLimitExceeded":         0,
		"UnauthorizedOperation":        0,
	} {
		if got := o.Refusal(&smithy.GenericAPIError{Code: code}); got != want {
			t.Errorf("%s: refused for %v, want %v", code, got, want)
		}
	}
	if got := o.Refusal(context.DeadlineExceeded); got != 0 {
		t.Errorf("a timeout refused for %v", got)
	}
}

func TestFallbacksTryEachTypeInEveryZone(t *testing.T) {
	got := fallbacks(Config{Region: "eu-north-1"}, cloud.SplitList("eu-north-1a, eu-north-1b"), cloud.SplitList("m7a.2xlarge,c6g.2xlarge"))
	want := []string{"eu-north-1a/m7a.2xlarge", "eu-north-1b/m7a.2xlarge", "eu-north-1a/c6g.2xlarge", "eu-north-1b/c6g.2xlarge"}
	if len(got) != len(want) {
		t.Fatalf("%d fallbacks, want %d", len(got), len(want))
	}
	for i, c := range got {
		if c.Region != "eu-north-1" || c.Zone+"/"+c.InstanceType != want[i] {
			t.Errorf("fallback %d = %s %s/%s, want %s", i, c.Region, c.Zone, c.InstanceType, want[i])
		}
	}
	if one := fallbacks(Config{}, nil, nil); len(one) != 1 || one[0].Zone != "" || one[0].InstanceType != "" {
		t.Errorf("nothing listed: %+v, want one config with the defaults", one)
	}
}

// THE POINT: a Spot worker is told how to hear the interruption notice, an
// on-demand one is not.
func TestOnlySpotInstancesWatchForInterruption(t *testing.T) {
	spot := offersOf([]Config{{Region: "r", Spot: true}})[0]
	if c := spot.PreemptionCheck(); !strings.Contains(c, "spot/instance-action") || !strings.Contains(c, "echo TRUE") {
		t.Errorf("spot check %q", c)
	}
	if c := offersOf([]Config{{Region: "r"}})[0].PreemptionCheck(); c != "" {
		t.Errorf("on-demand check %q, want none", c)
	}
}
