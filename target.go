package wings

import (
	"context"
	"io"
)

// Provisioner creates machines for wings to run workers on. Implement it to
// support a cloud wings does not ship.
type Provisioner interface {
	// Provision brings up one machine per lease and returns them once they accept
	// connections. When some cannot be had it returns those that came up, with an
	// error saying why the rest did not, and leaves none of the rest running; every
	// machine returned is the caller's. Each lease is a short, safe-to-embed id
	// wings minted; the machine must be findable by it afterwards and
	// [Machine.ID] must return it.
	Provision(ctx context.Context, leases []string) ([]Machine, error)
}

// Reattacher is a [Provisioner] that can recover machines it created earlier, so
// a restarted coordinator resumes them instead of destroying them. Optional but
// worth implementing.
type Reattacher interface {
	Provisioner

	// Reattach returns those of leases that still exist and are reachable,
	// re-establishing access as needed. A lease it cannot find is omitted, not an
	// error: the coordinator treats the rest as gone.
	Reattach(ctx context.Context, leases []string) ([]Machine, error)
}

// Releaser is a [Provisioner] that can delete machines knowing only their
// leases, so a machine wings asked for but lost hold of is deleted too. Optional
// but worth implementing.
type Releaser interface {
	Provisioner

	// Release deletes whatever exists for leases, running or not. A lease with
	// nothing left is not an error; nil means nothing is left for any.
	Release(ctx context.Context, leases []string) error
}

// Machine is one host a worker can be deployed onto.
type Machine interface {
	// ID returns the lease this machine was created for.
	ID() string

	// Upload writes exactly size bytes from src to remotePath, creating parent
	// directories, and makes it executable. src may not be seekable.
	Upload(ctx context.Context, src io.Reader, size int64, remotePath string) error

	// Start launches cmd in the background with env set, returning once it is
	// running.
	Start(ctx context.Context, cmd string, env map[string]string) error

	// Forward opens a tunnel to remotePort and returns a local address to dial.
	// The worker's broker binds to loopback and authenticates nobody, so the
	// tunnel is what keeps it off the public internet.
	Forward(ctx context.Context, remotePort int) (localAddr string, err error)

	// Close releases the machine and anything allocated for it.
	Close(ctx context.Context) error
}

// JobSized is a [Provisioner] that weighs its machine types by what a job costs
// on each. Optional: [Start] tells it how many jobs a worker on a machine of a
// given size runs, before it provisions anything; 0 for one whose memory holds
// no job, which it should not launch.
type JobSized interface {
	SizeJobs(slots func(MachineSize) int)
}

// Combiner is a [Provisioner] that -provider auto can join with the others the
// command line configures: mixed, every machine going to the best offer of any;
// otherwise the cheapest used alone until it cannot supply. Optional; without
// it the clouds are tried in name order.
type Combiner interface {
	Combine(others []Provisioner, mix bool) (Provisioner, error)
}

// MachineSize is what a machine has to run jobs on.
type MachineSize struct {
	CPUs     int     // hardware threads (vCPUs)
	Cores    int     // physical cores
	MemoryGB float64 // GiB; zero when unknown, and then memory does not limit
}

// Priced is a [Machine] that knows what it costs to keep running. Optional:
// with it, wings fills the machines cheapest per slot first, and empties and
// retires the costliest first.
type Priced interface {
	Machine

	// HourlyPrice is what the machine costs per hour, in US dollars; zero when
	// not known.
	HourlyPrice() float64
}

// Platformed is a [Machine] that says which platform its worker is built for.
// Optional: without it, a machine gets the one worker embedded, or else the one
// for [BuildConfig]'s platform (linux/amd64 by default).
type Platformed interface {
	Machine

	// Platform is the machine's GOOS/GOARCH, such as "linux/arm64".
	Platform() string
}

// WorkerLogger is a [Machine] that can show what the worker it started wrote.
// Optional: with it, a worker that fails to come up is reported with its own
// last words rather than only a timeout.
type WorkerLogger interface {
	Machine

	// WorkerLog returns up to the last lines lines the worker process wrote.
	WorkerLog(ctx context.Context, lines int) (string, error)
}

// Runner is a [Machine] that can run a shell command and return its output.
// Optional: with it, wings skips uploading a worker the machine already has and
// sends a missing one gzip-compressed, which needs sha256sum and gunzip there.
type Runner interface {
	Machine

	// Run executes cmd through the machine's shell, waits for it, and returns
	// its combined output. A non-zero exit is an error.
	Run(ctx context.Context, cmd string) (string, error)
}

// PreemptionCheckEnv names an environment variable a [Machine] may set in
// [Machine.Start]: a shell command that prints "TRUE" once the cloud is
// reclaiming the machine. A worker runs it over and over (it may block until
// something changes) and, on notice, moves its jobs and stops taking new ones
// before the connection dies.
const PreemptionCheckEnv = "WINGS_PREEMPTION_CHECK"

// StopMachineEnv names an environment variable a [Machine] may set in
// [Machine.Start]: a command that powers the machine off from the inside. A
// worker that has heard nothing from its coordinator for 15 minutes runs it, so a
// machine whose coordinator died stops billing. Set it only where wings owns the
// machine.
const StopMachineEnv = "WINGS_STOP_MACHINE"

// Prober is a [Machine] that can report whether it still exists, so a
// coordinator gives a confirmed-dead worker up at once rather than waiting out
// [Config.ReconnectTimeout]. Optional.
type Prober interface {
	Machine

	// Alive reports whether the machine still exists and is running or starting.
	// An error means the question could not be answered, and the coordinator
	// keeps waiting.
	Alive(ctx context.Context) (bool, error)
}

// Target says where workers run. Use [InProcess], [LocalProcess] or [Remote].
type Target struct {
	kind targetKind
	prov Provisioner
}

type targetKind int

const (
	targetInProcess targetKind = iota
	targetLocalProcess
	targetRemote
)

// InProcess runs workers as goroutines over an in-memory broker: no network, no
// child process. The fastest mode, and the one to test with.
func InProcess() Target { return Target{kind: targetInProcess} }

// LocalProcess runs each worker as a child copy of this binary over loopback
// gRPC: real process isolation without a cloud account.
func LocalProcess() Target { return Target{kind: targetLocalProcess} }

// Remote provisions machines through p and deploys this binary to each.
//
//	wings.Remote(gcp.New(gcp.Config{Project: "p", Zone: "europe-west1-b"}))
func Remote(p Provisioner) Target { return Target{kind: targetRemote, prov: p} }
