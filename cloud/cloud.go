// Package cloud is what every wings cloud provider shares: machines reached
// over SSH, fallbacks across machine types and zones tried cheapest per job
// first, prices, capacity refusals and benchmark kinds. A provider implements
// [Offer] against its cloud's API and hands its offers to [New].
package cloud

import (
	"context"
	"log/slog"
	"time"

	"github.com/ligustah/wings"
	"golang.org/x/crypto/ssh"
)

// Offer is one machine type in one zone of a cloud.
type Offer interface {
	// Type is the machine type. -bench measures each type as one kind, across
	// its zones.
	Type() string
	// Zone is where its machines are created.
	Zone() string
	// Platform is the GOOS/GOARCH a worker on it is built for, such as
	// "linux/arm64".
	Platform() string

	// Price looks up what one machine costs and how big it is.
	Price(ctx context.Context) (Price, error)

	// Create makes the machine for lease, letting a in, and returns it once it
	// has an address. If it fails after something may have been made, it
	// returns that too, and [New]'s provisioner deletes it.
	Create(ctx context.Context, lease string, a Access) (Instance, error)
	// Find returns the running machine made for lease, having let a in. A lease
	// without one is an error.
	Find(ctx context.Context, lease string, a Access) (Instance, error)
	// Release deletes whatever exists for lease, running or not. Nothing there
	// is not an error.
	Release(ctx context.Context, lease string) error

	// Refusal is how long to stop asking after Create failed with err: zero
	// when err says nothing about the offer, [Forever] when it will not change.
	Refusal(err error) time.Duration

	// PreemptionCheck is a shell command that prints "TRUE" once the cloud is
	// taking a machine back (see [wings.PreemptionCheckEnv]), or empty.
	PreemptionCheck() string
}

// Forever is a [Offer.Refusal] that does not run out.
const Forever time.Duration = -1

// Price is what one machine of an [Offer] costs and how big it is.
type Price struct {
	// PerHour is in US dollars.
	PerHour float64
	// CPUs counts hardware threads (vCPUs); Cores counts physical cores.
	CPUs, Cores int
	MemoryGB    float64
	Spot        bool
	// ValidFor is how long the price holds before it is read again; zero
	// means an hour.
	ValidFor time.Duration
}

func (p Price) size() wings.MachineSize {
	return wings.MachineSize{CPUs: p.CPUs, Cores: p.Cores, MemoryGB: p.MemoryGB}
}

// Access is the SSH login a machine must accept: User, with the public key in
// AuthorizedKey (an authorized_keys line).
type Access struct {
	User          string
	AuthorizedKey string
}

// Instance is one machine an [Offer] made.
type Instance interface {
	// Name is how logs name it.
	Name() string
	// Addr is the host SSH reaches it at.
	Addr() string
	// Alive reports whether it still exists and is running or starting.
	Alive(ctx context.Context) (bool, error)
	// Delete releases it and anything made for it.
	Delete(ctx context.Context) error
}

// Typed is an [Instance] that knows its machine type, as [Offer.Type] names it,
// so a machine found again goes to the offer of its own type.
type Typed interface {
	Type() string
}

// Options are what [New] needs besides the offers.
type Options struct {
	// User is the Linux account machines are logged into. Defaults to "wings".
	User string
	// HostKey verifies a machine's SSH host key. Nil accepts any key.
	HostKey ssh.HostKeyCallback
	// BootTimeout bounds waiting for a machine to accept SSH. Defaults to 5
	// minutes.
	BootTimeout time.Duration
	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

func (o Options) withDefaults() Options {
	if o.User == "" {
		o.User = "wings"
	}
	if o.BootTimeout == 0 {
		o.BootTimeout = 5 * time.Minute
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return o
}
