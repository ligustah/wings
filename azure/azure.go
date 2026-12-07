// Package azure provisions wings workers as Azure virtual machines. What every
// cloud shares is in [cloud]; this package is what talks to Azure.
package azure

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/arm"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/compute/armcompute/v9"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v9"
	"github.com/ligustah/wings"
	"github.com/ligustah/wings/cloud"
	"golang.org/x/crypto/ssh"
)

// Config describes the machines to provision on Azure.
type Config struct {
	// SubscriptionID is the subscription billed. Required.
	SubscriptionID string
	// ResourceGroup holds every resource wings makes; it must exist. Required.
	ResourceGroup string
	// Location is the region, e.g. "swedencentral". Required.
	Location string
	// Zone is the availability zone, "1" to "3". Empty lets Azure place the VM
	// anywhere in Location.
	Zone string

	// VMSize defaults to "Standard_D4als_v6" (4 vCPU, 8 GiB).
	VMSize string
	// Image is the "publisher:offer:sku:version" to boot. Empty uses the latest
	// Debian 12 for the size's CPU; any image works as long as it runs a static
	// Linux binary for that CPU and has sshd, scp and curl.
	Image string
	// DiskSizeGB is the OS disk size. Defaults to 50.
	DiskSizeGB int32
	// Spot requests Spot VMs — much cheaper, evictable mid-job. wings
	// redispatches a lost worker's work; an evicted VM is deleted, not stopped.
	Spot bool

	// NamePrefix prefixes every resource wings makes. Defaults to "wings".
	NamePrefix string
	// Tags are applied to each VM on top of the lease tag.
	Tags map[string]string

	// User is the Linux account wings creates and connects as. Defaults to
	// "wings".
	User string
	// HostKey verifies the machine's SSH host key. Nil accepts any key.
	HostKey ssh.HostKeyCallback
	// BootTimeout bounds waiting for a VM to accept SSH. Defaults to 5 minutes.
	BootTimeout time.Duration

	// Credential authenticates to Azure. Nil uses azidentity's default chain:
	// the AZURE_* environment variables, a managed identity, then the az CLI.
	Credential azcore.TokenCredential
	// ClientOptions are passed to every Azure client. Nil uses the defaults.
	ClientOptions *arm.ClientOptions

	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

// New returns a [wings.Provisioner] that creates Azure VMs, of the first
// config's size and zone until it cannot, then the next's; once every price is
// known, cheapest per job first. User, HostKey, BootTimeout and Logger are the
// first config's. VMs are deleted by [wings.Cluster.Stop], and billed until
// then.
//
//	wings.Start(ctx, wings.Config{
//		Target: wings.Remote(azure.New(azure.Config{
//			SubscriptionID: "…", ResourceGroup: "wings", Location: "swedencentral", Spot: true,
//		})),
//		Workers: 4,
//	})
func New(cfgs ...Config) wings.Provisioner {
	return cloud.New(offersOf(cfgs), options(cfgs))
}

func offersOf(cfgs []Config) []cloud.Offer {
	apis := map[string]*api{}
	out := make([]cloud.Offer, len(cfgs))
	for i, c := range cfgs {
		c = c.withDefaults()
		key := c.SubscriptionID + "/" + c.ResourceGroup + "/" + c.Location
		a := apis[key]
		if a == nil {
			a = &api{cfg: c}
			apis[key] = a
		}
		out[i] = &offer{cfg: c, api: a}
	}
	return out
}

func options(cfgs []Config) cloud.Options {
	if len(cfgs) == 0 {
		return cloud.Options{}
	}
	c := cfgs[0].withDefaults()
	return cloud.Options{User: c.User, HostKey: c.HostKey, BootTimeout: c.BootTimeout, Logger: c.Logger}
}

const defaultVMSize = "Standard_D4als_v6"

func (c Config) withDefaults() Config {
	if c.VMSize == "" {
		c.VMSize = defaultVMSize
	}
	if c.DiskSizeGB == 0 {
		c.DiskSizeGB = 50
	}
	if c.NamePrefix == "" {
		c.NamePrefix = "wings"
	}
	if c.User == "" {
		c.User = "wings"
	}
	if c.BootTimeout == 0 {
		c.BootTimeout = 5 * time.Minute
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// api is one subscription's clients for one resource group and location, made
// on first use and shared by its offers, with the network their VMs join.
type api struct {
	cfg Config

	once    sync.Once
	vms     *armcompute.VirtualMachinesClient
	skus    *armcompute.ResourceSKUsClient
	ips     *armnetwork.PublicIPAddressesClient
	nics    *armnetwork.InterfacesClient
	vnets   *armnetwork.VirtualNetworksClient
	nsgs    *armnetwork.SecurityGroupsClient
	pricing *http.Client
	err     error

	netMu  sync.Mutex
	subnet string
	nsg    string

	sizesMu sync.Mutex
	sizesAt time.Time
	sizes   map[string]*armcompute.ResourceSKU
}

func (a *api) clients() (*api, error) {
	a.once.Do(func() {
		c := a.cfg
		if c.SubscriptionID == "" || c.ResourceGroup == "" || c.Location == "" {
			a.err = errors.New("azure: Config needs a SubscriptionID, ResourceGroup and Location")
			return
		}
		cred := c.Credential
		if cred == nil {
			if cred, a.err = azidentity.NewDefaultAzureCredential(nil); a.err != nil {
				return
			}
		}
		opts := c.ClientOptions
		compute, err := armcompute.NewClientFactory(c.SubscriptionID, cred, opts)
		if err != nil {
			a.err = err
			return
		}
		network, err := armnetwork.NewClientFactory(c.SubscriptionID, cred, opts)
		if err != nil {
			a.err = err
			return
		}
		a.vms, a.skus = compute.NewVirtualMachinesClient(), compute.NewResourceSKUsClient()
		a.ips, a.nics = network.NewPublicIPAddressesClient(), network.NewInterfacesClient()
		a.vnets, a.nsgs = network.NewVirtualNetworksClient(), network.NewSecurityGroupsClient()
		a.pricing = http.DefaultClient
		if opts != nil && opts.Transport != nil {
			a.pricing = &http.Client{Transport: transportFunc(opts.Transport.Do)}
		}
	})
	return a, a.err
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// network makes, or finds, the virtual network and SSH security group every VM
// of the location joins. Both are kept when the VMs go: they cost nothing.
func (a *api) network(ctx context.Context) (subnet, nsg string, err error) {
	a.netMu.Lock()
	defer a.netMu.Unlock()
	if a.subnet != "" {
		return a.subnet, a.nsg, nil
	}
	c, name := a.cfg, a.cfg.NamePrefix+"-"+a.cfg.Location
	sgOp, err := a.nsgs.BeginCreateOrUpdate(ctx, c.ResourceGroup, name+"-ssh", armnetwork.SecurityGroup{
		Location: to.Ptr(c.Location),
		Properties: &armnetwork.SecurityGroupPropertiesFormat{SecurityRules: []*armnetwork.SecurityRule{{
			Name: to.Ptr("ssh"),
			Properties: &armnetwork.SecurityRulePropertiesFormat{
				Access: to.Ptr(armnetwork.SecurityRuleAccessAllow), Direction: to.Ptr(armnetwork.SecurityRuleDirectionInbound),
				Protocol: to.Ptr(armnetwork.SecurityRuleProtocolTCP), Priority: to.Ptr[int32](1000),
				SourceAddressPrefix: to.Ptr("*"), SourcePortRange: to.Ptr("*"),
				DestinationAddressPrefix: to.Ptr("*"), DestinationPortRange: to.Ptr("22"),
			},
		}}},
	}, nil)
	sg, err := await(ctx, sgOp, err)
	if err != nil {
		return "", "", fmt.Errorf("wings: SSH security group: %w", err)
	}
	vnetOp, err := a.vnets.BeginCreateOrUpdate(ctx, c.ResourceGroup, name, armnetwork.VirtualNetwork{
		Location: to.Ptr(c.Location),
		Properties: &armnetwork.VirtualNetworkPropertiesFormat{
			AddressSpace: &armnetwork.AddressSpace{AddressPrefixes: []*string{to.Ptr("10.73.0.0/16")}},
			Subnets: []*armnetwork.Subnet{{
				Name:       to.Ptr("workers"),
				Properties: &armnetwork.SubnetPropertiesFormat{AddressPrefix: to.Ptr("10.73.0.0/16")},
			}},
		},
	}, nil)
	vnet, err := await(ctx, vnetOp, err)
	if err != nil {
		return "", "", fmt.Errorf("wings: virtual network: %w", err)
	}
	if vnet.Properties == nil || len(vnet.Properties.Subnets) == 0 {
		return "", "", errors.New("wings: virtual network has no subnet")
	}
	a.subnet, a.nsg = deref(vnet.Properties.Subnets[0].ID, ""), deref(sg.ID, "")
	return a.subnet, a.nsg, nil
}

// await finishes the long-running operation p, begun with err.
func await[T any](ctx context.Context, p *runtime.Poller[T], err error) (T, error) {
	if err != nil {
		var zero T
		return zero, err
	}
	return p.PollUntilDone(ctx, &runtime.PollUntilDoneOptions{Frequency: 2 * time.Second})
}

// leaseTag names the tag that records a VM's lease.
const leaseTag = "wings-lease"

// armSize matches the sizes built on Arm CPUs: a "p" among the letters after the
// vCPU count, as in Standard_D8ps_v6 and Standard_B2pls_v2.
var armSize = regexp.MustCompile(`^Standard_[A-Za-z]+[0-9]+[a-z]*p[a-z]*_v[0-9]+$`)

// platformOf is the GOOS/GOARCH a worker on size is built for.
func platformOf(size string) string {
	if armSize.MatchString(size) {
		return "linux/arm64"
	}
	return "linux/amd64"
}

// offer is one VM size in one zone.
type offer struct {
	cfg Config
	api *api
}

var _ cloud.Offer = (*offer)(nil)

func (o *offer) Type() string     { return o.cfg.VMSize }
func (o *offer) Platform() string { return platformOf(o.cfg.VMSize) }

// Zone is the location and zone, e.g. "swedencentral-1", or the location
// alone when any zone will do.
func (o *offer) Zone() string {
	if o.cfg.Zone != "" {
		return o.cfg.Location + "-" + o.cfg.Zone
	}
	return o.cfg.Location
}

func (o *offer) PreemptionCheck() string {
	if o.cfg.Spot {
		return evictionCheck
	}
	return ""
}

// evictionCheck asks the instance metadata service for a scheduled Preempt
// event, which Azure posts about 30 seconds before it evicts a Spot VM.
const evictionCheck = `if curl -sf -H Metadata:true 'http://169.254.169.254/metadata/scheduledevents?api-version=2020-07-01'` +
	` | grep -q '"EventType" *: *"Preempt"'; then echo TRUE; fi`

// refusedFor is how long an offer out of capacity or quota is passed over.
const refusedFor = 2 * time.Minute

func (o *offer) Refusal(err error) time.Duration {
	var re *azcore.ResponseError
	if !errors.As(err, &re) {
		return 0
	}
	switch re.ErrorCode {
	case "SkuNotAvailable", "InvalidTemplateDeployment":
		return cloud.Forever
	case "AllocationFailed", "ZonalAllocationFailed", "OverconstrainedAllocationRequest",
		"OverconstrainedZonalAllocationRequest", "OperationNotAllowed", "QuotaExceeded",
		"PublicIPCountLimitReached", "SpotPriceTooLow":
		return refusedFor
	}
	return 0
}

func (o *offer) vmName(lease string) string { return o.cfg.NamePrefix + "-" + lease }

// image is the image reference to boot: Config.Image, or Debian 12 for the
// size's CPU.
func (o *offer) image() (*armcompute.ImageReference, error) {
	if o.cfg.Image == "" {
		sku := "12-gen2"
		if o.Platform() == "linux/arm64" {
			sku = "12-arm64"
		}
		return &armcompute.ImageReference{Publisher: to.Ptr("Debian"), Offer: to.Ptr("debian-12"), SKU: to.Ptr(sku), Version: to.Ptr("latest")}, nil
	}
	p := strings.Split(o.cfg.Image, ":")
	if len(p) != 4 {
		return nil, fmt.Errorf("azure: image %q: want publisher:offer:sku:version", o.cfg.Image)
	}
	return &armcompute.ImageReference{Publisher: &p[0], Offer: &p[1], SKU: &p[2], Version: &p[3]}, nil
}

func (o *offer) zones() []*string {
	if o.cfg.Zone == "" {
		return nil
	}
	return []*string{to.Ptr(o.cfg.Zone)}
}

func (o *offer) Create(ctx context.Context, lease string, acc cloud.Access) (cloud.Instance, error) {
	a, err := o.api.clients()
	if err != nil {
		return nil, err
	}
	img, err := o.image()
	if err != nil {
		return nil, err
	}
	subnet, nsg, err := a.network(ctx)
	if err != nil {
		return nil, err
	}
	name := o.vmName(lease)
	made := &instance{name: name, o: o}
	rg, loc := o.cfg.ResourceGroup, o.cfg.Location

	ipOp, err := a.ips.BeginCreateOrUpdate(ctx, rg, name+"-ip", armnetwork.PublicIPAddress{
		Location: to.Ptr(loc), Zones: o.zones(),
		SKU: &armnetwork.PublicIPAddressSKU{Name: to.Ptr(armnetwork.PublicIPAddressSKUNameStandard)},
		Properties: &armnetwork.PublicIPAddressPropertiesFormat{
			PublicIPAllocationMethod: to.Ptr(armnetwork.IPAllocationMethodStatic),
			DeleteOption:             to.Ptr(armnetwork.DeleteOptionsDelete),
		},
	}, nil)
	ip, err := await(ctx, ipOp, err)
	if err != nil {
		return made, fmt.Errorf("public IP: %w", err)
	}
	made.ip = deref(ip.Properties.IPAddress, "")
	nicOp, err := a.nics.BeginCreateOrUpdate(ctx, rg, name+"-nic", armnetwork.Interface{
		Location: to.Ptr(loc),
		Properties: &armnetwork.InterfacePropertiesFormat{
			NetworkSecurityGroup: &armnetwork.SecurityGroup{ID: to.Ptr(nsg)},
			IPConfigurations: []*armnetwork.InterfaceIPConfiguration{{
				Name: to.Ptr("primary"),
				Properties: &armnetwork.InterfaceIPConfigurationPropertiesFormat{
					Subnet:          &armnetwork.Subnet{ID: to.Ptr(subnet)},
					PublicIPAddress: &armnetwork.PublicIPAddress{ID: ip.ID},
				},
			}},
		},
	}, nil)
	nic, err := await(ctx, nicOp, err)
	if err != nil {
		return made, fmt.Errorf("network interface: %w", err)
	}

	vm := armcompute.VirtualMachine{
		Location: to.Ptr(loc), Zones: o.zones(), Tags: o.tags(lease),
		Properties: &armcompute.VirtualMachineProperties{
			HardwareProfile: &armcompute.HardwareProfile{VMSize: to.Ptr(armcompute.VirtualMachineSizeTypes(o.cfg.VMSize))},
			StorageProfile: &armcompute.StorageProfile{
				ImageReference: img,
				OSDisk: &armcompute.OSDisk{
					CreateOption: to.Ptr(armcompute.DiskCreateOptionTypesFromImage),
					DiskSizeGB:   to.Ptr(o.cfg.DiskSizeGB),
					DeleteOption: to.Ptr(armcompute.DiskDeleteOptionTypesDelete),
					ManagedDisk:  &armcompute.ManagedDiskParameters{StorageAccountType: to.Ptr(armcompute.StorageAccountTypesStandardSSDLRS)},
				},
			},
			OSProfile: &armcompute.OSProfile{
				ComputerName: to.Ptr(name), AdminUsername: to.Ptr(acc.User),
				LinuxConfiguration: &armcompute.LinuxConfiguration{
					DisablePasswordAuthentication: to.Ptr(true),
					SSH: &armcompute.SSHConfiguration{PublicKeys: []*armcompute.SSHPublicKey{{
						Path: to.Ptr("/home/" + acc.User + "/.ssh/authorized_keys"), KeyData: to.Ptr(acc.AuthorizedKey),
					}}},
				},
			},
			NetworkProfile: &armcompute.NetworkProfile{NetworkInterfaces: []*armcompute.NetworkInterfaceReference{{
				ID: nic.ID,
				Properties: &armcompute.NetworkInterfaceReferenceProperties{
					Primary: to.Ptr(true), DeleteOption: to.Ptr(armcompute.DeleteOptionsDelete),
				},
			}}},
		},
	}
	if o.cfg.Spot {
		vm.Properties.Priority = to.Ptr(armcompute.VirtualMachinePriorityTypesSpot)
		// Delete on eviction, not deallocate: wings never restarts one, and a
		// deallocated VM still bills for its disk.
		vm.Properties.EvictionPolicy = to.Ptr(armcompute.VirtualMachineEvictionPolicyTypesDelete)
		vm.Properties.BillingProfile = &armcompute.BillingProfile{MaxPrice: to.Ptr(-1.0)}
	}
	// Not cancelled with ctx: a delete sent before Azure has taken the create
	// finds nothing, and the VM then appears.
	createCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	vmOp, err := a.vms.BeginCreateOrUpdate(createCtx, rg, name, vm, nil)
	if _, err := await(ctx, vmOp, err); err != nil {
		return made, err
	}
	return made, nil
}

// Find pushes acc's key onto the VM with a run command, as a VM's SSH keys are
// fixed at creation.
func (o *offer) Find(ctx context.Context, lease string, acc cloud.Access) (cloud.Instance, error) {
	a, err := o.api.clients()
	if err != nil {
		return nil, err
	}
	name := o.vmName(lease)
	found := &instance{name: name, o: o}
	alive, err := found.Alive(ctx)
	if err != nil {
		return nil, err
	}
	if !alive {
		o.cfg.Logger.Info("wings: deleting a VM that is not running", "vm", name)
		if err := found.Delete(ctx); err != nil {
			o.cfg.Logger.Warn("wings: could not delete it", "vm", name, "err", err)
		}
		return nil, errors.New("no running VM for this lease")
	}
	ip, err := a.ips.Get(ctx, o.cfg.ResourceGroup, name+"-ip", nil)
	if err != nil {
		return nil, fmt.Errorf("public IP: %w", err)
	}
	found.ip = deref(ip.Properties.IPAddress, "")
	if found.ip == "" {
		return nil, errors.New("VM has no public IP")
	}
	script := fmt.Sprintf("printf '%%s\\n' %s >> /home/%s/.ssh/authorized_keys", shellQuote(acc.AuthorizedKey), acc.User)
	runOp, err := a.vms.BeginRunCommand(ctx, o.cfg.ResourceGroup, name, armcompute.RunCommandInput{
		CommandID: to.Ptr("RunShellScript"), Script: []*string{to.Ptr(script)},
	}, nil)
	if _, err := await(ctx, runOp, err); err != nil {
		return nil, fmt.Errorf("push key with a run command: %w", err)
	}
	return found, nil
}

// Release implements [cloud.Offer].
func (o *offer) Release(ctx context.Context, lease string) error {
	return (&instance{name: o.vmName(lease), o: o}).Delete(ctx)
}

func (o *offer) tags(lease string) map[string]*string {
	tags := map[string]*string{leaseTag: to.Ptr(lease)}
	for k, v := range o.cfg.Tags {
		tags[k] = to.Ptr(v)
	}
	return tags
}

// shellQuote wraps s for a POSIX shell.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// instance is one VM, with the public IP and network interface made for it.
type instance struct {
	name, ip string
	o        *offer
}

func (i *instance) Name() string { return i.name }
func (i *instance) Addr() string { return i.ip }

func (i *instance) Alive(ctx context.Context) (bool, error) {
	a, err := i.o.api.clients()
	if err != nil {
		return false, err
	}
	view, err := a.vms.InstanceView(ctx, i.o.cfg.ResourceGroup, i.name, nil)
	if isNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	for _, s := range view.Statuses {
		switch deref(s.Code, "") {
		case "PowerState/running", "PowerState/starting":
			return true, nil
		}
	}
	return false, nil
}

// Delete deletes the VM, which takes its disk, network interface and IP with
// it, then whichever of those a failed create left behind.
func (i *instance) Delete(ctx context.Context) error {
	a, err := i.o.api.clients()
	if err != nil {
		return err
	}
	rg := i.o.cfg.ResourceGroup
	var errs []error
	gone := func(err error) {
		if err != nil && !isNotFound(err) {
			errs = append(errs, err)
		}
	}
	vmDel, err := a.vms.BeginDelete(ctx, rg, i.name, nil)
	_, err = await(ctx, vmDel, err)
	gone(err)
	nicDel, err := a.nics.BeginDelete(ctx, rg, i.name+"-nic", nil)
	_, err = await(ctx, nicDel, err)
	gone(err)
	ipDel, err := a.ips.BeginDelete(ctx, rg, i.name+"-ip", nil)
	_, err = await(ctx, ipDel, err)
	gone(err)
	return errors.Join(errs...)
}

// isNotFound reports whether Azure said the resource does not exist.
func isNotFound(err error) bool {
	var re *azcore.ResponseError
	return errors.As(err, &re) && (re.StatusCode == http.StatusNotFound || strings.HasSuffix(re.ErrorCode, "NotFound"))
}

func deref[T any](p *T, otherwise T) T {
	if p == nil {
		return otherwise
	}
	return *p
}
