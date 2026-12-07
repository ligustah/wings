// Package aws provisions wings workers as EC2 instances. What every cloud
// shares is in [cloud]; this package is what talks to EC2.
package aws

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/ec2instanceconnect"
	"github.com/aws/aws-sdk-go-v2/service/pricing"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/aws/smithy-go"
	"github.com/ligustah/wings"
	"github.com/ligustah/wings/cloud"
	"golang.org/x/crypto/ssh"
)

// Config describes the machines to provision on EC2.
type Config struct {
	// Region is where instances are created, e.g. "eu-west-1". Required.
	Region string
	// Zone is the availability zone, e.g. "eu-west-1a". Empty uses a subnet of
	// the region's default VPC, whichever zone it is in.
	Zone string

	// InstanceType defaults to "m5.xlarge" (4 vCPU, 16 GiB).
	InstanceType string
	// AMI is the image to boot. Empty resolves the latest Amazon Linux 2023
	// image for the region and the instance type's CPU; any image works as long
	// as it runs a static Linux binary for that CPU and has sshd, scp and curl.
	AMI string
	// DiskSizeGB is the root volume size. Defaults to 50.
	DiskSizeGB int32
	// SubnetID places instances in a specific subnet, and so its zone. Empty
	// uses the default subnet of Zone.
	SubnetID string
	// SecurityGroupIDs attach to each instance and must allow inbound SSH from
	// the coordinator. Empty makes wings create one per instance that allows TCP
	// 22 from anywhere and deletes it with the instance.
	SecurityGroupIDs []string
	// Spot requests Spot instances — much cheaper, reclaimable mid-job. wings
	// redispatches a lost worker's work, so this is safe for idempotent work; a
	// reclaimed instance is terminated, not stopped.
	Spot bool

	// NamePrefix prefixes the Name tag of each instance. Defaults to "wings".
	NamePrefix string
	// Tags are applied to each instance on top of the Name and lease tags.
	Tags map[string]string

	// User is the Linux account wings creates and connects as. Defaults to
	// "wings".
	User string
	// HostKey verifies the machine's SSH host key. Nil accepts any key.
	HostKey ssh.HostKeyCallback

	// BootTimeout bounds waiting for an instance to accept SSH. Defaults to
	// 5 minutes.
	BootTimeout time.Duration

	// ConfigOptions are passed to config.LoadDefaultConfig; Region is applied on
	// top. Empty uses the default credential chain and shared config.
	ConfigOptions []func(*config.LoadOptions) error

	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

// New returns a [wings.Provisioner] that creates EC2 instances, of the first
// config's instance type and zone until it cannot, then the next's; once every
// price is known, cheapest per job first. User, HostKey, BootTimeout and Logger
// are the first config's. Instances are terminated by [wings.Cluster.Stop], and
// billed until then.
//
//	wings.Start(ctx, wings.Config{
//		Target:  wings.Remote(aws.New(aws.Config{Region: "eu-west-1", Spot: true})),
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
		a := apis[c.Region]
		if a == nil {
			a = &api{region: c.Region, opts: c.ConfigOptions}
			apis[c.Region] = a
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

const defaultInstanceType = "m5.xlarge"

func (c Config) withDefaults() Config {
	if c.InstanceType == "" {
		c.InstanceType = defaultInstanceType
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

// api is one region's clients, made on first use and shared by its offers.
type api struct {
	region string
	opts   []func(*config.LoadOptions) error

	once    sync.Once
	ec2     *ec2.Client
	connect *ec2instanceconnect.Client
	ssm     *ssm.Client
	pricing *pricing.Client
	err     error
}

// pricingRegion serves the Price List API for every region.
const pricingRegion = "us-east-1"

func (a *api) clients(ctx context.Context) (*api, error) {
	a.once.Do(func() {
		if a.region == "" {
			a.err = errors.New("aws: Config needs a Region")
			return
		}
		opts := append([]func(*config.LoadOptions) error{config.WithRegion(a.region)}, a.opts...)
		cfg, err := config.LoadDefaultConfig(context.WithoutCancel(ctx), opts...)
		if err != nil {
			a.err = fmt.Errorf("wings: aws config: %w", err)
			return
		}
		a.ec2 = ec2.NewFromConfig(cfg)
		a.connect = ec2instanceconnect.NewFromConfig(cfg)
		a.ssm = ssm.NewFromConfig(cfg)
		a.pricing = pricing.NewFromConfig(cfg, func(o *pricing.Options) { o.Region = pricingRegion })
	})
	return a, a.err
}

// leaseTag names the tag that records a machine's lease, so a reattach can
// find an instance a previous coordinator created.
const leaseTag = "wings-lease"

// al2023Param is the SSM public parameter naming the latest Amazon Linux 2023
// AMI for an architecture in each region.
const al2023Param = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-"

// graviton matches the instance families built on Arm CPUs: a1, and those with a
// "g" after the generation, such as c7g, m7gd, t4g and im4gn.
var graviton = regexp.MustCompile(`^(a1|[a-z]+[0-9]+g[a-z]*)$`)

// platformOf is the GOOS/GOARCH a worker on instanceType is built for.
func platformOf(instanceType string) string {
	family, _, _ := strings.Cut(instanceType, ".")
	if graviton.MatchString(family) {
		return "linux/arm64"
	}
	return "linux/amd64"
}

// offer is one instance type in one zone.
type offer struct {
	cfg Config
	api *api

	placeOnce sync.Once
	subnet    string
	zone      string
	placeErr  error

	amiOnce sync.Once
	ami     string
	amiErr  error
}

var _ cloud.Offer = (*offer)(nil)

func (o *offer) Type() string     { return o.cfg.InstanceType }
func (o *offer) Platform() string { return platformOf(o.cfg.InstanceType) }

// Zone is the availability zone asked for, or the region when any will do.
func (o *offer) Zone() string {
	if o.cfg.Zone != "" {
		return o.cfg.Zone
	}
	return o.cfg.Region
}

func (o *offer) PreemptionCheck() string {
	if o.cfg.Spot {
		return interruptionCheck
	}
	return ""
}

// interruptionCheck asks the instance metadata service (IMDSv2, which Amazon
// Linux 2023 requires) for a Spot interruption notice, given about two minutes
// ahead.
const interruptionCheck = `t=$(curl -sf -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 300' http://169.254.169.254/latest/api/token)` +
	` && if curl -sf -o /dev/null -H "X-aws-ec2-metadata-token: $t" http://169.254.169.254/latest/meta-data/spot/instance-action; then echo TRUE; fi`

// refusedFor is how long an offer out of capacity or quota is passed over, so a
// fallback chain does not pay a doomed launch in it on every scale-up.
const refusedFor = 2 * time.Minute

func (o *offer) Refusal(err error) time.Duration {
	var api smithy.APIError
	if !errors.As(err, &api) {
		return 0
	}
	switch api.ErrorCode() {
	case "Unsupported":
		return cloud.Forever
	case "InsufficientInstanceCapacity", "InsufficientCapacity", "SpotMaxPriceTooLow",
		"MaxSpotInstanceCountExceeded", "VcpuLimitExceeded", "InstanceLimitExceeded",
		"InsufficientFreeAddressesInSubnet":
		return refusedFor
	}
	return 0
}

// place resolves the subnet instances go into, and so their zone.
func (o *offer) place(ctx context.Context) (subnet, zone string, err error) {
	o.placeOnce.Do(func() { o.subnet, o.zone, o.placeErr = o.findSubnet(ctx) })
	return o.subnet, o.zone, o.placeErr
}

func (o *offer) findSubnet(ctx context.Context) (string, string, error) {
	a, err := o.api.clients(ctx)
	if err != nil {
		return "", "", err
	}
	in := &ec2.DescribeSubnetsInput{}
	switch {
	case o.cfg.SubnetID != "":
		in.SubnetIds = []string{o.cfg.SubnetID}
	case o.cfg.Zone != "":
		in.Filters = []ec2types.Filter{
			{Name: awssdk.String("default-for-az"), Values: []string{"true"}},
			{Name: awssdk.String("availability-zone"), Values: []string{o.cfg.Zone}},
		}
	default:
		in.Filters = []ec2types.Filter{{Name: awssdk.String("default-for-az"), Values: []string{"true"}}}
	}
	out, err := a.ec2.DescribeSubnets(ctx, in)
	if err != nil {
		return "", "", fmt.Errorf("wings: find a subnet: %w", err)
	}
	if len(out.Subnets) == 0 {
		return "", "", fmt.Errorf("wings: no default subnet in %s; set Config.SubnetID", o.Zone())
	}
	s := out.Subnets[0]
	return awssdk.ToString(s.SubnetId), awssdk.ToString(s.AvailabilityZone), nil
}

// resolveAMI returns the configured AMI, or the region's latest Amazon Linux
// 2023 image for the instance type's CPU.
func (o *offer) resolveAMI(ctx context.Context) (string, error) {
	o.amiOnce.Do(func() {
		if o.ami = o.cfg.AMI; o.ami != "" {
			return
		}
		arch := "x86_64"
		if o.Platform() == "linux/arm64" {
			arch = "arm64"
		}
		out, err := o.api.ssm.GetParameter(ctx, &ssm.GetParameterInput{Name: awssdk.String(al2023Param + arch)})
		if err != nil {
			o.amiErr = fmt.Errorf("wings: resolve default AMI: %w", err)
			return
		}
		o.ami = awssdk.ToString(out.Parameter.Value)
	})
	return o.ami, o.amiErr
}

func (o *offer) instanceName(lease string) string { return o.cfg.NamePrefix + "-" + lease }

func (o *offer) Create(ctx context.Context, lease string, acc cloud.Access) (cloud.Instance, error) {
	a, err := o.api.clients(ctx)
	if err != nil {
		return nil, err
	}
	subnet, _, err := o.place(ctx)
	if err != nil {
		return nil, err
	}
	ami, err := o.resolveAMI(ctx)
	if err != nil {
		return nil, err
	}
	name := o.instanceName(lease)
	made := &instance{name: name, o: o}

	// A per-instance security group, deleted with the instance, when the caller
	// gave none: the default VPC's group does not allow inbound SSH.
	sgs := o.cfg.SecurityGroupIDs
	if len(sgs) == 0 {
		sg, err := o.createSecurityGroup(ctx, name, subnet)
		if err != nil {
			return nil, err
		}
		made.ownedSG = sg
		sgs = []string{sg}
	}

	input := &ec2.RunInstancesInput{
		ImageId:      awssdk.String(ami),
		InstanceType: ec2types.InstanceType(o.cfg.InstanceType),
		MinCount:     awssdk.Int32(1),
		MaxCount:     awssdk.Int32(1),
		UserData:     awssdk.String(userData(acc.User, acc.AuthorizedKey)),
		NetworkInterfaces: []ec2types.InstanceNetworkInterfaceSpecification{{
			DeviceIndex:              awssdk.Int32(0),
			SubnetId:                 awssdk.String(subnet),
			Groups:                   sgs,
			AssociatePublicIpAddress: awssdk.Bool(true),
			DeleteOnTermination:      awssdk.Bool(true),
		}},
		BlockDeviceMappings: []ec2types.BlockDeviceMapping{{
			DeviceName: awssdk.String("/dev/xvda"),
			Ebs: &ec2types.EbsBlockDevice{
				VolumeSize:          awssdk.Int32(o.cfg.DiskSizeGB),
				VolumeType:          ec2types.VolumeTypeGp3,
				DeleteOnTermination: awssdk.Bool(true),
			},
		}},
		TagSpecifications: []ec2types.TagSpecification{{
			ResourceType: ec2types.ResourceTypeInstance,
			Tags:         o.tags(name, lease),
		}},
	}
	if o.cfg.Spot {
		input.InstanceMarketOptions = &ec2types.InstanceMarketOptionsRequest{
			MarketType: ec2types.MarketTypeSpot,
			SpotOptions: &ec2types.SpotMarketOptions{
				// Terminate on reclaim, not stop: wings never restarts one, and a
				// stopped instance still bills for its volume.
				InstanceInterruptionBehavior: ec2types.InstanceInterruptionBehaviorTerminate,
			},
		}
	}

	// Not cancelled with ctx: cut short, it leaves an instance whose id is unknown.
	runCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	out, err := a.ec2.RunInstances(runCtx, input)
	if err != nil {
		return made, err
	}
	if len(out.Instances) == 0 {
		return made, errors.New("run instances returned none")
	}
	made.id = awssdk.ToString(out.Instances[0].InstanceId)
	made.ip, err = o.awaitPublicIP(ctx, made.id)
	return made, err
}

// Find pushes acc's key with EC2 Instance Connect, valid for about a minute:
// long enough for the dial that follows.
func (o *offer) Find(ctx context.Context, lease string, acc cloud.Access) (cloud.Instance, error) {
	a, err := o.api.clients(ctx)
	if err != nil {
		return nil, err
	}
	found, state, err := o.lookup(ctx, lease)
	if err != nil {
		return nil, fmt.Errorf("not found: %w", err)
	}
	if found == nil {
		return nil, errors.New("no instance for this lease")
	}
	if state != ec2types.InstanceStateNameRunning {
		// Not serving and never resumed; terminate it so it stops billing.
		o.cfg.Logger.Info("wings: terminating an instance that is not running", "instance", found.name)
		if err := found.Delete(ctx); err != nil {
			o.cfg.Logger.Warn("wings: could not terminate it", "instance", found.name, "err", err)
		}
		return nil, errors.New("instance is not running")
	}
	if found.ip == "" {
		return nil, errors.New("instance has no public IP")
	}
	if _, err := a.connect.SendSSHPublicKey(ctx, &ec2instanceconnect.SendSSHPublicKeyInput{
		InstanceId:     awssdk.String(found.id),
		InstanceOSUser: awssdk.String(acc.User),
		SSHPublicKey:   awssdk.String(acc.AuthorizedKey),
	}); err != nil {
		return nil, fmt.Errorf("push key with instance connect: %w", err)
	}
	return found, nil
}

// Release implements [cloud.Offer].
func (o *offer) Release(ctx context.Context, lease string) error {
	if _, err := o.api.clients(ctx); err != nil {
		return err
	}
	found, _, err := o.lookup(ctx, lease)
	if err != nil || found == nil {
		return err
	}
	return found.Delete(ctx)
}

// lookup returns the instance tagged with lease and its state, or nil if every
// one is terminated or terminating.
func (o *offer) lookup(ctx context.Context, lease string) (*instance, ec2types.InstanceStateName, error) {
	out, err := o.api.ec2.DescribeInstances(ctx, &ec2.DescribeInstancesInput{
		Filters: []ec2types.Filter{
			{Name: awssdk.String("tag:" + leaseTag), Values: []string{lease}},
			{Name: awssdk.String("instance-state-name"), Values: []string{"pending", "running", "stopping", "stopped"}},
		},
	})
	if err != nil {
		return nil, "", err
	}
	var inst *ec2types.Instance
	for _, r := range out.Reservations {
		if len(r.Instances) > 0 {
			inst = &r.Instances[0]
			break
		}
	}
	if inst == nil {
		return nil, "", nil
	}
	name := o.instanceName(lease)
	found := &instance{name: name, o: o, id: awssdk.ToString(inst.InstanceId), ip: awssdk.ToString(inst.PublicIpAddress), typ: string(inst.InstanceType)}
	for _, g := range inst.SecurityGroups {
		if awssdk.ToString(g.GroupName) == name+"-ssh" {
			found.ownedSG = awssdk.ToString(g.GroupId)
		}
	}
	var state ec2types.InstanceStateName
	if inst.State != nil {
		state = inst.State.Name
	}
	return found, state, nil
}

// awaitPublicIP polls until the instance is running and has a public IP.
func (o *offer) awaitPublicIP(ctx context.Context, id string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, o.cfg.BootTimeout)
	defer cancel()
	for {
		out, err := o.api.ec2.DescribeInstances(ctx, &ec2.DescribeInstancesInput{InstanceIds: []string{id}})
		if err == nil {
			for _, r := range out.Reservations {
				for _, inst := range r.Instances {
					if inst.State != nil && inst.State.Name == ec2types.InstanceStateNameRunning {
						if ip := awssdk.ToString(inst.PublicIpAddress); ip != "" {
							return ip, nil
						}
					}
				}
			}
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("never got a public IP: %w", ctx.Err())
		case <-time.After(3 * time.Second):
		}
	}
}

// createSecurityGroup makes a group allowing inbound SSH in the subnet's VPC.
func (o *offer) createSecurityGroup(ctx context.Context, name, subnet string) (string, error) {
	subs, err := o.api.ec2.DescribeSubnets(ctx, &ec2.DescribeSubnetsInput{SubnetIds: []string{subnet}})
	if err != nil || len(subs.Subnets) == 0 {
		return "", fmt.Errorf("wings: look up subnet %s: %w", subnet, err)
	}
	sg, err := o.api.ec2.CreateSecurityGroup(ctx, &ec2.CreateSecurityGroupInput{
		GroupName:   awssdk.String(name + "-ssh"),
		Description: awssdk.String("wings worker SSH access"),
		VpcId:       subs.Subnets[0].VpcId,
	})
	if err != nil {
		return "", fmt.Errorf("wings: create security group: %w", err)
	}
	id := awssdk.ToString(sg.GroupId)
	if _, err := o.api.ec2.AuthorizeSecurityGroupIngress(ctx, &ec2.AuthorizeSecurityGroupIngressInput{
		GroupId: awssdk.String(id),
		IpPermissions: []ec2types.IpPermission{{
			IpProtocol: awssdk.String("tcp"),
			FromPort:   awssdk.Int32(22),
			ToPort:     awssdk.Int32(22),
			IpRanges:   []ec2types.IpRange{{CidrIp: awssdk.String("0.0.0.0/0"), Description: awssdk.String("wings SSH")}},
		}},
	}); err != nil {
		_, _ = o.api.ec2.DeleteSecurityGroup(ctx, &ec2.DeleteSecurityGroupInput{GroupId: awssdk.String(id)})
		return "", fmt.Errorf("wings: open SSH on security group: %w", err)
	}
	return id, nil
}

func (o *offer) tags(name, lease string) []ec2types.Tag {
	tags := []ec2types.Tag{
		{Key: awssdk.String("Name"), Value: awssdk.String(name)},
		{Key: awssdk.String(leaseTag), Value: awssdk.String(lease)},
	}
	for k, v := range o.cfg.Tags {
		tags = append(tags, ec2types.Tag{Key: awssdk.String(k), Value: awssdk.String(v)})
	}
	return tags
}

// userData is a cloud-init shell script that creates the login user and installs
// the run's public key, base64-encoded as EC2 requires.
func userData(user, authorizedKey string) string {
	script := fmt.Sprintf(`#!/bin/bash
set -e
id -u %[1]s >/dev/null 2>&1 || useradd -m -s /bin/bash %[1]s
install -d -m 700 -o %[1]s -g %[1]s /home/%[1]s/.ssh
printf '%%s\n' %[2]s > /home/%[1]s/.ssh/authorized_keys
chown %[1]s:%[1]s /home/%[1]s/.ssh/authorized_keys
chmod 600 /home/%[1]s/.ssh/authorized_keys
`, user, shellQuote(authorizedKey))
	return base64.StdEncoding.EncodeToString([]byte(script))
}

// shellQuote wraps s for a POSIX shell.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// instance is one EC2 instance, and the security group wings made for it.
type instance struct {
	name, id, ip string
	typ          string
	ownedSG      string
	o            *offer
}

func (i *instance) Name() string { return i.name }

// Type is the instance's type, known for an instance found again.
func (i *instance) Type() string { return i.typ }
func (i *instance) Addr() string { return i.ip }

func (i *instance) Alive(ctx context.Context) (bool, error) {
	out, err := i.o.api.ec2.DescribeInstances(ctx, &ec2.DescribeInstancesInput{InstanceIds: []string{i.id}})
	if err != nil {
		if isNotFound(err) {
			return false, nil
		}
		return false, err
	}
	for _, r := range out.Reservations {
		for _, inst := range r.Instances {
			if inst.State == nil {
				return false, nil
			}
			switch inst.State.Name {
			case ec2types.InstanceStateNameRunning, ec2types.InstanceStateNamePending:
				return true, nil
			}
			return false, nil
		}
	}
	return false, nil
}

// Delete terminates the instance, then deletes the security group wings made
// for it, which cannot go while the instance holds it.
func (i *instance) Delete(ctx context.Context) error {
	var err error
	if i.id != "" {
		_, err = i.o.api.ec2.TerminateInstances(ctx, &ec2.TerminateInstancesInput{InstanceIds: []string{i.id}})
		if isNotFound(err) {
			err = nil
		}
	}
	if i.ownedSG != "" {
		i.deleteOwnedSG(ctx)
	}
	return err
}

// deleteOwnedSG waits for the instance to terminate, then deletes its security
// group. Best-effort: a leaked group costs nothing and is named for its lease.
func (i *instance) deleteOwnedSG(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, i.o.cfg.BootTimeout)
	defer cancel()
	for {
		gone := i.id == ""
		if !gone {
			out, err := i.o.api.ec2.DescribeInstances(ctx, &ec2.DescribeInstancesInput{InstanceIds: []string{i.id}})
			gone = err == nil
			if err == nil {
				for _, r := range out.Reservations {
					for _, inst := range r.Instances {
						if inst.State != nil && inst.State.Name != ec2types.InstanceStateNameTerminated {
							gone = false
						}
					}
				}
			}
		}
		if gone {
			if _, err := i.o.api.ec2.DeleteSecurityGroup(ctx, &ec2.DeleteSecurityGroupInput{GroupId: awssdk.String(i.ownedSG)}); err != nil {
				i.o.cfg.Logger.Warn("wings: could not delete security group", "group", i.ownedSG, "err", err)
			}
			return
		}
		select {
		case <-ctx.Done():
			i.o.cfg.Logger.Warn("wings: gave up deleting security group", "group", i.ownedSG)
			return
		case <-time.After(5 * time.Second):
		}
	}
}

// isNotFound reports whether EC2 said the instance does not exist.
func isNotFound(err error) bool {
	var api smithy.APIError
	return errors.As(err, &api) && strings.Contains(api.ErrorCode(), "NotFound")
}
