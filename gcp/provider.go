package gcp

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"

	"github.com/ligustah/wings"
	"github.com/ligustah/wings/cloud"
)

// Importing this package registers the "gcp" provider, so a program can select
// it with `-target remote -provider gcp` while naming no cloud in its own code.
func init() { wings.RegisterProvider(&provider{}) }

type provider struct {
	project     string
	zone        string
	machineType string
	image       string
	diskGB      int64
	diskType    string
	preemptible bool
	networkTier string
	namePrefix  string
	user        string
}

func (p *provider) Name() string { return "gcp" }

// Flags registers -gcp.project, -gcp.zone and the rest under a "gcp." prefix.
func (p *provider) Flags(fs *flag.FlagSet) {
	fs.StringVar(&p.project, "project", "", "GCP project id (default from GOOGLE_CLOUD_PROJECT or the GOOGLE_APPLICATION_CREDENTIALS key)")
	fs.StringVar(&p.zone, "zone", "", "GCP zone, e.g. europe-west1-b (required for -provider gcp); "+
		"a comma-separated list falls back zone by zone when one is out of capacity")
	fs.StringVar(&p.machineType, "machine-type", "", "machine type (default e2-standard-4); "+
		"a comma-separated list falls back type by type, each tried in every zone before the next, "+
		"cheapest per job first once the billing catalog has priced them all; "+
		"auto (or auto-<vCPUs>, default 8) stands for every current family and shape of that size")
	fs.StringVar(&p.image, "image", "", "source image (default the latest Debian 12 for each machine type's CPU)")
	fs.Int64Var(&p.diskGB, "disk-gb", 0, "boot disk size in GB (default 50)")
	fs.StringVar(&p.diskType, "disk-type", "", "boot disk type, e.g. pd-balanced (default one each machine type takes)")
	fs.BoolVar(&p.preemptible, "spot", true,
		"use preemptible Spot instances: much cheaper, reclaimable mid-job, and the "+
			"default; pass -gcp.spot=false for on-demand")
	fs.StringVar(&p.networkTier, "network-tier", "", "network tier of each worker's external IP: standard or premium "+
		"(default standard where the region offers it: its internet egress costs less)")
	fs.StringVar(&p.namePrefix, "name-prefix", "", "prefix for instance names (default wings)")
	fs.StringVar(&p.user, "user", "", "Linux account to create and connect as (default wings)")
}

const projectHint = " (or set GOOGLE_CLOUD_PROJECT, or point GOOGLE_APPLICATION_CREDENTIALS at a service-account key)"

func (p *provider) New() (wings.Provisioner, error) {
	if p.project == "" {
		p.project = inferProject()
	}
	switch {
	case p.project == "" && p.zone == "":
		return nil, errors.New("-gcp.project and -gcp.zone are required" + projectHint)
	case p.project == "":
		return nil, errors.New("-gcp.project is required" + projectHint)
	case p.zone == "":
		return nil, errors.New("-gcp.zone is required")
	}
	tier, ok := networkTier(p.networkTier)
	if !ok {
		return nil, fmt.Errorf("-gcp.network-tier %q: want standard or premium", p.networkTier)
	}

	cfg := Config{
		Project:     p.project,
		NetworkTier: tier,
		SourceImage: p.image,
		DiskSizeGB:  p.diskGB,
		DiskType:    p.diskType,
		Preemptible: p.preemptible,
		NamePrefix:  p.namePrefix,
		User:        p.user,
	}
	types, err := cloud.ExpandAuto(cloud.SplitList(p.machineType), Candidates)
	if err != nil {
		return nil, fmt.Errorf("-gcp.machine-type %w", err)
	}
	cfgs := fallbacks(cfg, cloud.SplitList(p.zone), types)
	if len(cfgs) == 0 {
		return nil, errors.New("-gcp.zone is required")
	}
	offers, err := cloud.WithWorkers(offersOf(cfgs), wings.EmbeddedWorkers(), slog.Default())
	if err != nil {
		return nil, err
	}
	return cloud.New(offers, options(cfgs)), nil
}

// fallbacks is base in every zone for each machine type, in the order they are
// tried: the first type in every zone, then the next type.
func fallbacks(base Config, zones, types []string) []Config {
	if len(types) == 0 {
		types = []string{""}
	}
	var out []Config
	for _, t := range types {
		for _, z := range zones {
			c := base
			c.Zone, c.MachineType = z, t
			out = append(out, c)
		}
	}
	return out
}

// inferProject finds the project the environment names when no flag does: the
// variables Google's SDKs read, then the project of the service-account key
// GOOGLE_APPLICATION_CREDENTIALS points at. Empty when none says.
func inferProject() string {
	for _, v := range []string{"GOOGLE_CLOUD_PROJECT", "CLOUDSDK_CORE_PROJECT"} {
		if p := os.Getenv(v); p != "" {
			return p
		}
	}
	path := os.Getenv("GOOGLE_APPLICATION_CREDENTIALS")
	if path == "" {
		return ""
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	var key struct {
		ProjectID string `json:"project_id"`
	}
	if json.Unmarshal(b, &key) != nil {
		return ""
	}
	return key.ProjectID
}
