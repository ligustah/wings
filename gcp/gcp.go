package gcp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"

	compute "cloud.google.com/go/compute/apiv1"
	"cloud.google.com/go/compute/apiv1/computepb"
	"github.com/ligustah/wings"
	"github.com/ligustah/wings/cloud"
	"golang.org/x/crypto/ssh"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

// Config describes the machines to provision on Google Compute Engine.
type Config struct {
	// Project is the GCP project id. Required.
	Project string
	// Zone is where instances are created, e.g. "europe-west1-b". Required.
	Zone string

	// MachineType defaults to "e2-standard-4".
	MachineType string
	// SourceImage defaults to the latest Debian 12 for the machine type's CPU.
	// Any image works as long as it runs a static Linux binary for that CPU and
	// has sshd.
	SourceImage string
	// DiskSizeGB defaults to 50.
	DiskSizeGB int64
	// DiskType is the boot disk's type, such as "pd-balanced". It defaults to
	// one the machine type takes: Hyperdisk Balanced on the fourth generation
	// (n4, c4, c4a), which takes nothing else.
	DiskType string
	// Network defaults to "global/networks/default".
	Network string
	// NetworkTier is the tier of each instance's external IP: "STANDARD" or
	// "PREMIUM". It defaults to STANDARD where the region offers it, since
	// Standard egress costs less, and PREMIUM elsewhere.
	NetworkTier string
	// Preemptible requests Spot instances — much cheaper, reclaimable mid-job.
	// wings redispatches a lost worker's work, so this is safe for idempotent
	// work. A preempted instance deletes itself rather than stopping.
	Preemptible bool

	// NamePrefix prefixes generated instance names. Defaults to "wings".
	NamePrefix string
	// Labels are applied to each instance. Useful for finding strays.
	Labels map[string]string

	// User is the Linux account wings creates and connects as. Defaults to
	// "wings".
	User string
	// HostKey verifies the machine's SSH host key. Nil accepts any key — see
	// [sshx.InsecureIgnoreHostKey] for exactly what that gives up.
	HostKey ssh.HostKeyCallback

	// BootTimeout bounds waiting for an instance to accept SSH. Defaults to
	// 5 minutes.
	BootTimeout time.Duration

	// ClientOptions are passed to the Compute API client. Empty uses
	// Application Default Credentials.
	ClientOptions []option.ClientOption

	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

// New returns a [wings.Provisioner] that creates Compute Engine instances, of
// the first config's machine type and zone until it cannot, then the next's;
// once every price is known, cheapest per job first. User, HostKey, BootTimeout
// and Logger are the first config's. Instances are deleted by
// [wings.Cluster.Stop], and billed until then.
//
//	wings.Start(ctx, wings.Config{
//		Target:  wings.Remote(gcp.New(gcp.Config{Project: "p", Zone: "europe-west1-b"})),
//		Workers: 4,
//	})
func New(cfgs ...Config) wings.Provisioner {
	return cloud.New(offersOf(cfgs), options(cfgs))
}

func offersOf(cfgs []Config) []cloud.Offer {
	out := make([]cloud.Offer, len(cfgs))
	for i, c := range cfgs {
		out[i] = &offer{cfg: c.withDefaults()}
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

const defaultMachineType = "e2-standard-4"

func (c Config) withDefaults() Config {
	if c.MachineType == "" {
		c.MachineType = defaultMachineType
	}
	if c.SourceImage == "" {
		c.SourceImage = defaultImage(c.MachineType)
	}
	if c.DiskType == "" {
		c.DiskType = defaultDiskType(c.MachineType)
	}
	if c.DiskSizeGB == 0 {
		c.DiskSizeGB = 50
	}
	if c.Network == "" {
		c.Network = "global/networks/default"
	}
	if c.NetworkTier == "" {
		c.NetworkTier = defaultNetworkTier(c.Zone)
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

// offer is one machine type in one zone.
type offer struct {
	cfg Config

	once      sync.Once
	client    *compute.InstancesClient
	clientErr error
}

var _ cloud.Offer = (*offer)(nil)

func (o *offer) Type() string     { return o.cfg.MachineType }
func (o *offer) Zone() string     { return o.cfg.Zone }
func (o *offer) Platform() string { return platformOf(o.cfg.MachineType) }

func (o *offer) Price(ctx context.Context) (cloud.Price, error) {
	perHour, cpus, memGB, err := hourlyPrice(ctx, o.cfg)
	if err != nil {
		return cloud.Price{}, err
	}
	return cloud.Price{
		PerHour: perHour, CPUs: int(cpus), Cores: coresOf(o.cfg.MachineType, int(cpus)), MemoryGB: memGB,
		Spot: o.cfg.Preemptible, ValidFor: priceValidity,
	}, nil
}

func (o *offer) PreemptionCheck() string {
	if o.cfg.Preemptible {
		return preemptionCheck
	}
	return ""
}

// preemptionCheck blocks until the instance's preempted flag changes and
// prints it, so the worker hears the ~30s notice at once.
const preemptionCheck = "curl -sf -H 'Metadata-Flavor: Google' " +
	"'http://metadata.google.internal/computeMetadata/v1/instance/preempted?wait_for_change=true'"

// refusedFor is how long a zone out of quota or capacity is passed over, so a
// fallback chain does not pay a doomed create in it on every scale-up.
const refusedFor = 2 * time.Minute

func (o *offer) Refusal(err error) time.Duration {
	gerr, ok := errors.AsType[*googleapi.Error](err)
	if !ok {
		return 0
	}
	switch {
	case gerr.Code == http.StatusBadRequest && strings.Contains(gerr.Message, "machineType"):
		return cloud.Forever
	case strings.Contains(gerr.Message, "QUOTA_EXCEEDED"), strings.Contains(gerr.Message, "RESOURCE_POOL_EXHAUSTED"),
		gerr.Code == http.StatusForbidden && strings.Contains(gerr.Message, "Quota"):
		return refusedFor
	}
	return 0
}

func (o *offer) instances(ctx context.Context) (*compute.InstancesClient, error) {
	o.once.Do(func() {
		// Detached from the caller's context: the client outlives the call.
		o.client, o.clientErr = compute.NewInstancesRESTClient(context.WithoutCancel(ctx), o.cfg.ClientOptions...)
		if o.clientErr != nil {
			o.clientErr = fmt.Errorf("wings: compute client: %w", o.clientErr)
		}
	})
	return o.client, o.clientErr
}

// instanceName is deterministic in the lease, so a reattach can find it.
func (o *offer) instanceName(lease string) string { return o.cfg.NamePrefix + "-" + lease }

func sshKeys(a cloud.Access) *computepb.Items {
	return &computepb.Items{Key: new("ssh-keys"), Value: new(a.User + ":" + a.AuthorizedKey)}
}

func (o *offer) Create(ctx context.Context, lease string, a cloud.Access) (cloud.Instance, error) {
	if o.cfg.Project == "" || o.cfg.Zone == "" {
		return nil, errors.New("gcp: Config needs both Project and Zone")
	}
	client, err := o.instances(ctx)
	if err != nil {
		return nil, err
	}
	name := o.instanceName(lease)
	inst := o.spec(name, a)

	// Returned with every error from here on: a failed Insert may have been
	// accepted, and the instance must still be deleted.
	made := &instance{name: name, o: o, client: client}
	// Not cancelled with ctx: a delete sent before GCP has taken the insert finds
	// nothing, and the instance then appears.
	insertCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	op, err := client.Insert(insertCtx, &computepb.InsertInstanceRequest{
		Project: o.cfg.Project, Zone: o.cfg.Zone, InstanceResource: inst,
	})
	if err != nil {
		return made, err
	}
	if err := op.Wait(ctx); err != nil {
		return made, err
	}
	got, err := client.Get(ctx, &computepb.GetInstanceRequest{Project: o.cfg.Project, Zone: o.cfg.Zone, Instance: name})
	if err != nil {
		return made, fmt.Errorf("describe: %w", err)
	}
	if made.ip = externalIP(got); made.ip == "" {
		return made, errors.New("no external IP; wings reaches workers over SSH and needs one")
	}
	return made, nil
}

// spec is the instance Create asks for.
func (o *offer) spec(name string, a cloud.Access) *computepb.Instance {
	inst := &computepb.Instance{
		Name:        new(name),
		MachineType: new(fmt.Sprintf("zones/%s/machineTypes/%s", o.cfg.Zone, o.cfg.MachineType)),
		Disks: []*computepb.AttachedDisk{{
			Boot:       new(true),
			AutoDelete: new(true),
			InitializeParams: &computepb.AttachedDiskInitializeParams{
				SourceImage: new(o.cfg.SourceImage),
				DiskSizeGb:  new(o.cfg.DiskSizeGB),
			},
		}},
		NetworkInterfaces: []*computepb.NetworkInterface{{
			Network: new(o.cfg.Network),
			AccessConfigs: []*computepb.AccessConfig{{
				Name:        new("External NAT"),
				Type:        new("ONE_TO_ONE_NAT"),
				NetworkTier: new(o.cfg.NetworkTier),
			}},
		}},
		Metadata: &computepb.Metadata{
			Items: []*computepb.Items{
				sshKeys(a),
				// OS Login ignores metadata SSH keys; disable it so the key
				// above is honored regardless of the project default.
				{Key: new("enable-oslogin"), Value: new("FALSE")},
			},
		},
		Labels: o.cfg.Labels,
	}
	if o.cfg.Preemptible {
		inst.Scheduling = &computepb.Scheduling{
			ProvisioningModel: new("SPOT"),
			Preemptible:       new(true),
			// Delete on preemption, not stop: wings never restarts one, and a
			// stopped instance still bills for its disk.
			InstanceTerminationAction: new("DELETE"),
		}
	}
	if o.cfg.DiskType != "" {
		inst.Disks[0].InitializeParams.DiskType = new(fmt.Sprintf("zones/%s/diskTypes/%s", o.cfg.Zone, o.cfg.DiskType))
	}
	return inst
}

// Find installs a's key on the instance through the metadata API.
func (o *offer) Find(ctx context.Context, lease string, a cloud.Access) (cloud.Instance, error) {
	if o.cfg.Project == "" || o.cfg.Zone == "" {
		return nil, errors.New("gcp: Config needs both Project and Zone")
	}
	client, err := o.instances(ctx)
	if err != nil {
		return nil, err
	}
	name := o.instanceName(lease)
	got, err := client.Get(ctx, &computepb.GetInstanceRequest{Project: o.cfg.Project, Zone: o.cfg.Zone, Instance: name})
	if err != nil {
		return nil, fmt.Errorf("not found: %w", err)
	}
	found := &instance{name: name, o: o, client: client, ip: externalIP(got), typ: path.Base(got.GetMachineType())}
	if status := got.GetStatus(); status != "RUNNING" {
		// Not serving and never resumed; a stopped instance bills for its disk.
		o.cfg.Logger.Info("wings: deleting an instance that is not running", "instance", name, "status", status)
		if err := found.Delete(ctx); err != nil {
			o.cfg.Logger.Warn("wings: could not delete it", "instance", name, "err", err)
		}
		return nil, fmt.Errorf("instance is %s, not RUNNING", status)
	}
	if found.ip == "" {
		return nil, errors.New("instance has no external IP")
	}

	// The fingerprint is GCE's optimistic-concurrency token for the write.
	meta := got.GetMetadata()
	items := []*computepb.Items{sshKeys(a)}
	for _, it := range meta.GetItems() {
		if it.GetKey() != "ssh-keys" {
			items = append(items, it)
		}
	}
	op, err := client.SetMetadata(ctx, &computepb.SetMetadataInstanceRequest{
		Project: o.cfg.Project, Zone: o.cfg.Zone, Instance: name,
		MetadataResource: &computepb.Metadata{Fingerprint: meta.Fingerprint, Items: items},
	})
	if err != nil {
		return nil, fmt.Errorf("install key: %w", err)
	}
	if err := op.Wait(ctx); err != nil {
		return nil, fmt.Errorf("install key: %w", err)
	}
	return found, nil
}

// Release implements [cloud.Offer].
func (o *offer) Release(ctx context.Context, lease string) error {
	if o.cfg.Project == "" || o.cfg.Zone == "" {
		return errors.New("gcp: Config needs both Project and Zone")
	}
	client, err := o.instances(ctx)
	if err != nil {
		return err
	}
	return (&instance{name: o.instanceName(lease), o: o, client: client}).Delete(ctx)
}

func externalIP(inst *computepb.Instance) string {
	for _, ni := range inst.GetNetworkInterfaces() {
		for _, ac := range ni.GetAccessConfigs() {
			if ip := ac.GetNatIP(); ip != "" {
				return ip
			}
		}
	}
	return ""
}

// instance is one Compute Engine instance.
type instance struct {
	name, ip string
	typ      string
	o        *offer
	client   *compute.InstancesClient
}

func (i *instance) Name() string { return i.name }

// Type is the instance's machine type, known for an instance found again.
func (i *instance) Type() string { return i.typ }
func (i *instance) Addr() string { return i.ip }

func (i *instance) Alive(ctx context.Context) (bool, error) {
	got, err := i.client.Get(ctx, &computepb.GetInstanceRequest{Project: i.o.cfg.Project, Zone: i.o.cfg.Zone, Instance: i.name})
	if err != nil {
		if isNotFound(err) {
			return false, nil
		}
		return false, err
	}
	switch got.GetStatus() {
	case "RUNNING", "STAGING", "PROVISIONING", "REPAIRING":
		return true, nil
	}
	return false, nil
}

func (i *instance) Delete(ctx context.Context) error {
	op, err := i.client.Delete(ctx, &computepb.DeleteInstanceRequest{Project: i.o.cfg.Project, Zone: i.o.cfg.Zone, Instance: i.name})
	if err == nil {
		err = op.Wait(ctx)
	}
	if isNotFound(err) {
		return nil
	}
	return err
}

// isNotFound reports whether the API said the instance does not exist.
func isNotFound(err error) bool {
	gerr, ok := errors.AsType[*googleapi.Error](err)
	return ok && gerr.Code == http.StatusNotFound
}
