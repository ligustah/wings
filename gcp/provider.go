package gcp

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ligustah/wings"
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
		"cheapest per job first once the billing catalog has priced them all")
	fs.StringVar(&p.image, "image", "", "source image (default the latest Debian 12 for each machine type's CPU)")
	fs.Int64Var(&p.diskGB, "disk-gb", 0, "boot disk size in GB (default 50)")
	fs.StringVar(&p.diskType, "disk-type", "", "boot disk type, e.g. pd-balanced (default one each machine type takes)")
	fs.BoolVar(&p.preemptible, "spot", true,
		"use preemptible Spot instances: much cheaper, reclaimable mid-job, and the "+
			"default; pass -gcp.spot=false for on-demand")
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

	cfg := Config{
		Project:     p.project,
		SourceImage: p.image,
		DiskSizeGB:  p.diskGB,
		DiskType:    p.diskType,
		Preemptible: p.preemptible,
		NamePrefix:  p.namePrefix,
		User:        p.user,
	}
	cfgs := fallbacks(cfg, splitList(p.zone), splitList(p.machineType))
	if len(cfgs) == 0 {
		return nil, errors.New("-gcp.zone is required")
	}
	cfgs, err := withWorkers(cfgs, wings.EmbeddedWorkers(), slog.Default())
	if err != nil {
		return nil, err
	}
	if len(cfgs) == 1 {
		return New(cfgs[0]), nil
	}
	c := &cheapestFirst{ps: make([]*gcpProvisioner, len(cfgs))}
	for i, cfg := range cfgs {
		p := New(cfg).(*gcpProvisioner)
		p.slots, p.group = &c.slots, c
		c.ps[i] = p
	}
	for _, p := range c.ps {
		p.lookUpPrice(context.Background())
	}
	return c, nil
}

// cheapestFirst tries its provisioners in the order given until every one's
// price is known, and from then on cheapest per job first, the order given
// among equals.
type cheapestFirst struct {
	ps          []*gcpProvisioner
	slots       atomic.Pointer[func(cpus, cores int) int]
	cost        atomic.Pointer[func(kind string) (float64, bool)]
	priceLogged sync.Once
}

var (
	_ wings.Reattacher = (*cheapestFirst)(nil)
	_ wings.JobSized   = (*cheapestFirst)(nil)
	_ wings.Kinded     = (*cheapestFirst)(nil)
)

// Kinds implements [wings.Kinded]: one kind per machine type, tried across its
// zones.
func (c *cheapestFirst) Kinds() []wings.Kind {
	var out []wings.Kind
	byType := map[string]*cheapestFirst{}
	for _, p := range c.ps {
		t := p.cfg.MachineType
		k := byType[t]
		if k == nil {
			k = &cheapestFirst{}
			byType[t] = k
			out = append(out, wings.Kind{Name: t, Provisioner: k})
		}
		k.ps = append(k.ps, p)
	}
	return out
}

// RankBy implements [wings.Kinded]: once cost knows every machine type, they are
// tried cheapest by it first.
func (c *cheapestFirst) RankBy(cost func(kind string) (float64, bool)) { c.cost.Store(&cost) }

// SizeJobs implements [wings.JobSized].
func (c *cheapestFirst) SizeJobs(slots func(cpus, cores int) int) {
	c.slots.Store(&slots)
	c.logPrices()
}

// logPrices logs every provisioner's price, cheapest per job first, once all
// the lookups are over and jobs are sized.
func (c *cheapestFirst) logPrices() {
	s := c.slots.Load()
	if s == nil || slices.ContainsFunc(c.ps, func(p *gcpProvisioner) bool { return !p.priced.Load() }) {
		return
	}
	c.priceLogged.Do(func() {
		order := slices.Clone(c.ps)
		slices.SortStableFunc(order, func(a, b *gcpProvisioner) int { return cmp.Compare(a.perJob(*s), b.perJob(*s)) })
		for _, p := range order {
			if p.cpus.Load() > 0 {
				p.logPriceLine(*s)
			}
		}
	})
}

func (c *cheapestFirst) order() []*gcpProvisioner {
	var slots func(int, int) int
	if s := c.slots.Load(); s != nil {
		slots = *s
	}
	order := slices.Clone(c.ps)
	if !slices.ContainsFunc(order, func(p *gcpProvisioner) bool { return p.perJob(slots) == 0 }) {
		slices.SortStableFunc(order, func(a, b *gcpProvisioner) int { return cmp.Compare(a.perJob(slots), b.perJob(slots)) })
	}
	if cost := c.cost.Load(); cost != nil {
		measured := map[string]float64{}
		for _, p := range order {
			v, ok := (*cost)(p.cfg.MachineType)
			if !ok {
				return order
			}
			measured[p.cfg.MachineType] = v
		}
		slices.SortStableFunc(order, func(a, b *gcpProvisioner) int {
			return cmp.Compare(measured[a.cfg.MachineType], measured[b.cfg.MachineType])
		})
	}
	return order
}

func (c *cheapestFirst) chain() wings.Reattacher {
	order := c.order()
	specs := make([]wings.ProvisionerSpec, len(order))
	for i, p := range order {
		specs[i] = wings.ProvisionerSpec{Provisioner: p}
	}
	return wings.Provisioners(specs...).(wings.Reattacher)
}

func (c *cheapestFirst) Provision(ctx context.Context, leases []string) ([]wings.Machine, error) {
	c.awaitPrices(ctx)
	return c.chain().Provision(ctx, leases)
}

// priceWait bounds how long a provision waits on price lookups still out, after
// which it takes the types in the order given.
var priceWait = 30 * time.Second

// awaitPrices waits for every price lookup to finish, up to priceWait, so the
// first machines are the cheapest rather than the first listed.
func (c *cheapestFirst) awaitPrices(ctx context.Context) {
	unpriced := func() bool {
		return slices.ContainsFunc(c.ps, func(p *gcpProvisioner) bool { return !p.priced.Load() })
	}
	if !unpriced() {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, priceWait)
	defer cancel()
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for unpriced() {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (c *cheapestFirst) Reattach(ctx context.Context, leases []string) ([]wings.Machine, error) {
	return c.chain().Reattach(ctx, leases)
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

func splitList(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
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
