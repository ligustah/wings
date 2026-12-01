package azure

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/ligustah/wings"
	"github.com/ligustah/wings/cloud"
)

// Importing this package registers the "azure" provider, so a program can
// select it with `-target remote -provider azure` while naming no cloud in its
// own code.
func init() { wings.RegisterProvider(&provider{}) }

type provider struct {
	subscription  string
	resourceGroup string
	location      string
	zone          string
	vmSize        string
	image         string
	diskGB        int64
	spot          bool
	namePrefix    string
	user          string
	credentials   string
}

func (p *provider) Name() string { return "azure" }

// Flags registers -azure.location and the rest under an "azure." prefix.
func (p *provider) Flags(fs *flag.FlagSet) {
	fs.StringVar(&p.subscription, "subscription", "", "Azure subscription id (default AZURE_SUBSCRIPTION_ID)")
	fs.StringVar(&p.resourceGroup, "resource-group", "wings", "resource group that holds the VMs; it must exist (see wings permissions azure)")
	fs.StringVar(&p.location, "location", "", "Azure region, e.g. swedencentral (required for -provider azure)")
	fs.StringVar(&p.zone, "zone", "", "availability zone, 1 to 3 (default any); "+
		"a comma-separated list falls back zone by zone when one is out of capacity")
	fs.StringVar(&p.vmSize, "vm-size", "", "VM size (default "+defaultVMSize+"); "+
		"a comma-separated list falls back size by size, each tried in every zone before the next, "+
		"cheapest per job first once every price is known; "+
		"auto (or auto-<vCPUs>, default 8) stands for every current family and shape of that size")
	fs.StringVar(&p.image, "image", "", "image as publisher:offer:sku:version (default the latest Debian 12 for each size's CPU)")
	fs.Int64Var(&p.diskGB, "disk-gb", 0, "OS disk size in GB (default 50)")
	fs.BoolVar(&p.spot, "spot", true,
		"use Spot VMs: much cheaper, evictable mid-job, and the default; pass -azure.spot=false for pay-as-you-go")
	fs.StringVar(&p.namePrefix, "name-prefix", "", "prefix for resource names (default wings)")
	fs.StringVar(&p.user, "user", "", "Linux account to create and connect as (default wings)")
	fs.StringVar(&p.credentials, "credentials", "", "service principal file written by wings permissions azure "+
		"(default AZURE_CREDENTIALS_FILE, else azidentity's chain: AZURE_* variables, managed identity, az login)")
}

func (p *provider) New() (wings.Provisioner, error) {
	sub := p.subscription
	if sub == "" {
		sub = os.Getenv("AZURE_SUBSCRIPTION_ID")
	}
	switch {
	case sub == "":
		return nil, errors.New("-azure.subscription is required (or set AZURE_SUBSCRIPTION_ID)")
	case p.location == "":
		return nil, errors.New("-azure.location is required")
	}
	base := Config{
		SubscriptionID: sub, ResourceGroup: p.resourceGroup, Location: p.location,
		Image: p.image, DiskSizeGB: int32(p.diskGB), Spot: p.spot, NamePrefix: p.namePrefix, User: p.user,
	}
	file := p.credentials
	if file == "" {
		file = os.Getenv("AZURE_CREDENTIALS_FILE")
	}
	if file != "" {
		cred, err := credentialsFrom(file)
		if err != nil {
			return nil, err
		}
		base.Credential = cred
	}
	sizes, err := cloud.ExpandAuto(cloud.SplitList(p.vmSize), Candidates)
	if err != nil {
		return nil, fmt.Errorf("-azure.vm-size %w", err)
	}
	cfgs := fallbacks(base, cloud.SplitList(p.zone), sizes)
	offers, err := cloud.WithWorkers(offersOf(cfgs), wings.EmbeddedWorkers(), slog.Default())
	if err != nil {
		return nil, err
	}
	return cloud.New(offers, options(cfgs)), nil
}

// credentialsFrom reads a service principal as `az ad sp create-for-rbac`
// prints it.
func credentialsFrom(file string) (*azidentity.ClientSecretCredential, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("azure credentials: %w", err)
	}
	var sp struct{ AppID, Password, Tenant string }
	if err := json.Unmarshal(b, &sp); err != nil || sp.AppID == "" || sp.Password == "" || sp.Tenant == "" {
		return nil, fmt.Errorf("azure credentials %s: want the appId, password and tenant az ad sp create-for-rbac prints", file)
	}
	return azidentity.NewClientSecretCredential(sp.Tenant, sp.AppID, sp.Password, nil)
}

// fallbacks is base in every zone for each size, in the order they are tried:
// the first size in every zone, then the next size.
func fallbacks(base Config, zones, sizes []string) []Config {
	if len(zones) == 0 {
		zones = []string{""}
	}
	if len(sizes) == 0 {
		sizes = []string{""}
	}
	var out []Config
	for _, s := range sizes {
		for _, z := range zones {
			c := base
			c.Zone, c.VMSize = z, s
			out = append(out, c)
		}
	}
	return out
}
