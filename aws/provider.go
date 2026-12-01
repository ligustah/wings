package aws

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"

	"github.com/ligustah/wings"
	"github.com/ligustah/wings/cloud"
)

// Importing this package registers the "aws" provider, so a program can select
// it with `-target remote -provider aws` while naming no cloud in its own code.
func init() { wings.RegisterProvider(&provider{}) }

type provider struct {
	region       string
	zone         string
	instanceType string
	ami          string
	diskGB       int64
	subnet       string
	spot         bool
	namePrefix   string
	user         string
}

func (p *provider) Name() string { return "aws" }

// Flags registers -aws.region and the rest under an "aws." prefix.
func (p *provider) Flags(fs *flag.FlagSet) {
	fs.StringVar(&p.region, "region", "", "AWS region, e.g. eu-west-1 (required for -provider aws)")
	fs.StringVar(&p.zone, "zone", "", "availability zone, e.g. eu-west-1a (default a default subnet's); "+
		"a comma-separated list falls back zone by zone when one is out of capacity")
	fs.StringVar(&p.instanceType, "instance-type", "", "instance type (default "+defaultInstanceType+"); "+
		"a comma-separated list falls back type by type, each tried in every zone before the next, "+
		"cheapest per job first once every price is known; "+
		"auto (or auto-<vCPUs>, default 8) stands for every current family and shape of that size")
	fs.StringVar(&p.ami, "ami", "", "AMI id (default the latest Amazon Linux 2023 for each instance type's CPU)")
	fs.Int64Var(&p.diskGB, "disk-gb", 0, "root volume size in GB (default 50)")
	fs.StringVar(&p.subnet, "subnet", "", "subnet id (default the default subnet of each zone)")
	fs.BoolVar(&p.spot, "spot", true,
		"use Spot instances: much cheaper, reclaimable mid-job, and the default; "+
			"pass -aws.spot=false for on-demand")
	fs.StringVar(&p.namePrefix, "name-prefix", "", "prefix for the instance Name tag (default wings)")
	fs.StringVar(&p.user, "user", "", "Linux account to create and connect as (default wings)")
}

func (p *provider) New() (wings.Provisioner, error) {
	if p.region == "" {
		return nil, errors.New("-aws.region is required")
	}
	if p.subnet != "" && len(cloud.SplitList(p.zone)) > 1 {
		return nil, errors.New("-aws.subnet places every instance in its zone; give one -aws.zone or none")
	}
	types, err := cloud.ExpandAuto(cloud.SplitList(p.instanceType), Candidates)
	if err != nil {
		return nil, fmt.Errorf("-aws.instance-type %w", err)
	}
	cfgs := fallbacks(Config{
		Region:     p.region,
		AMI:        p.ami,
		DiskSizeGB: int32(p.diskGB),
		SubnetID:   p.subnet,
		Spot:       p.spot,
		NamePrefix: p.namePrefix,
		User:       p.user,
	}, cloud.SplitList(p.zone), types)
	offers, err := cloud.WithWorkers(offersOf(cfgs), wings.EmbeddedWorkers(), slog.Default())
	if err != nil {
		return nil, err
	}
	return cloud.New(offers, options(cfgs)), nil
}

// fallbacks is base in every zone for each instance type, in the order they are
// tried: the first type in every zone, then the next type.
func fallbacks(base Config, zones, types []string) []Config {
	if len(zones) == 0 {
		zones = []string{""}
	}
	if len(types) == 0 {
		types = []string{""}
	}
	var out []Config
	for _, t := range types {
		for _, z := range zones {
			c := base
			c.Zone, c.InstanceType = z, t
			out = append(out, c)
		}
	}
	return out
}
