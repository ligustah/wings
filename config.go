package wings

import (
	"cmp"
	"log/slog"
	"math"
	"runtime"
	"strconv"
	"time"

	"github.com/ligustah/wings/flow"
)

// Environment variables wings sets on a worker — the whole contract between a
// coordinator and a worker, so a worker can be started by hand for debugging.
const (
	envMode           = "WINGS_MODE"
	envListen         = "WINGS_LISTEN"
	envDir            = "WINGS_DIR"
	envBroker         = "WINGS_BROKER"
	envConcurrency    = "WINGS_CONCURRENCY"
	envCPUsPerJob     = "WINGS_CPUS_PER_JOB"
	envCoresPerJob    = "WINGS_CORES_PER_JOB"
	envMemPerJob      = "WINGS_MEM_PER_JOB"
	envFillCPU        = "WINGS_FILL_CPU"
	envJobTimeout     = "WINGS_JOB_TIMEOUT"
	envWorkerID       = "WINGS_WORKER_ID"
	envCompression    = "WINGS_COMPRESSION"
	envCommitInterval = "WINGS_COMMIT_INTERVAL"
	envPreemptAfter   = "WINGS_PREEMPT_AFTER"
	envLogLevel       = "WINGS_LOG_LEVEL"
	envLogBytes       = "WINGS_LOG_BYTES"
	// envOrphanAfter, when set, has a worker stop once its broker has served
	// nothing that long, running StopMachineEnv's command if its machine set one.
	envOrphanAfter = "WINGS_ORPHAN_AFTER"
	// envP2PJoin is the coordinator's peer address a p2p worker child joins; its
	// presence is what tells the child to bring up its own cluster node rather
	// than a broker of its own. envP2PRF carries the replication factor.
	envP2PJoin = "WINGS_P2P_JOIN"
	envP2PRF   = "WINGS_P2P_RF"
	// envHeadscaleURL and envHeadscaleAuthKey point wings at a hosted Tailscale
	// control plane: set both (a .env file is loaded if present) and, with -p2p,
	// every node enrols onto that tailnet so peers behind different NATs form one
	// cluster. The control plane must serve a publicly trusted TLS cert.
	envHeadscaleURL     = "HEADSCALE_URL"
	envHeadscaleAuthKey = "HEADSCALE_PRE_AUTH_KEY"

	// envP2POverlayControl and envP2POverlayAuthKey carry the control URL and
	// pre-auth key from the coordinator to a p2p worker child: given both, the
	// child brings its node up on a tsnet node reachable only through the overlay.
	// Absent, the child binds plain TCP.
	envP2POverlayControl = "WINGS_P2P_OVERLAY_CONTROL"
	envP2POverlayAuthKey = "WINGS_P2P_OVERLAY_AUTHKEY"

	modeWorker = "worker"

	// readyPrefix precedes the address a worker prints once its broker serves,
	// so the parent reads the port rather than guessing one.
	readyPrefix = "WINGS_READY "

	// maxMessage is the largest gRPC message coordinator and worker exchange.
	// Well above gRPC's 4MiB default: an oversized read is indistinguishable
	// from a dropped connection, which would redispatch the job into a loop.
	maxMessage = 64 << 20

	// txMaxBytes bounds what a recording puts in one worker transaction, which
	// the coordinator holds whole while applying it, and one recorded event,
	// which must fit in a message with room to spare.
	txMaxBytes = maxMessage / 2

	// maxResult is the largest encoded result a worker will send, below
	// maxMessage by room for a record's framing. Enforced worker-side, where the
	// result is in hand before it is committed.
	maxResult = maxMessage - maxMessage/8

	// resultBatch is how many results the coordinator reads at once; halved when
	// a batch is too large to carry, grown back on success.
	resultBatch = 256

	// watchdogInterval is how often outstanding jobs are checked against their
	// deadlines.
	watchdogInterval = time.Second
	// forgetGoneEvery paces the removal of fenced p2p nodes nobody answers for,
	// so one the cluster refuses to remove isn't retried every watchdog tick.
	forgetGoneEvery = 10 * time.Second

	// rebalanceAfter is how long a job waits unstarted on one worker's queue,
	// while another has less to do, before it is moved.
	rebalanceAfter = watchdogInterval

	// rebalanceStep bounds the moves one rebalance sweep makes.
	rebalanceStep = 64

	// defaultRemotePort is the loopback port a remote worker's broker binds.
	defaultRemotePort = 9440

	// defaultDataDir is a coordinator's data directory when Config.Dir is unset:
	// a directory in the working directory, kept — a durable run's state belongs
	// somewhere it survives, which a temp dir is not.
	defaultDataDir = "wings-data"

	// defaultWorkerDataDir is a worker's data directory when it is started by hand
	// without WINGS_DIR; a coordinator always sets one. Named apart from
	// defaultDataDir so a worker and a coordinator in one directory do not clash.
	defaultWorkerDataDir = "wings-worker-data"
)

// pollInterval bounds one blocking read of a worker's results, beats or
// cancellations; expiry means the worker produced nothing, not that anything is
// wrong. A var so tests can shorten it.
var pollInterval = 30 * time.Second

// The coordinator's pull of a worker can wedge inside the broker on a
// transaction it can neither finish nor abandon, without returning to be
// retried. These bound that: while the coordinator is behind the worker's own
// committed offsets and applying nothing new, pullInterruptGrace is how long
// before the pull is reconnected (which clears a transient stall), and
// pullFaultGrace how long before the worker is treated as lost and its jobs
// redispatched, so a run recovers or fails rather than hanging forever. A
// pull that is merely slow keeps advancing and never trips either, and nor does
// one frozen while a read of the coordinator's own store takes pullLocalStall
// or longer: that stall is the coordinator's. Vars so tests can change them.
var (
	pullWatchInterval  = 5 * time.Second
	pullInterruptGrace = 45 * time.Second
	pullFaultGrace     = 2 * time.Minute
	pullLocalStall     = 10 * time.Second
)

// Config configures a [Cluster].
type Config struct {
	// Target says where workers run. The zero value is [InProcess].
	Target Target

	// Workers is the worker count to keep — a dead or preempted worker is
	// replaced. Defaults to 1 for [InProcess], 2 otherwise. Ignored when Scaling
	// is set.
	Workers int

	// Scaling makes the worker count follow the queue. The zero value is off,
	// and is provider-independent.
	Scaling Scaling

	// Concurrency is how many threads one worker runs at once; a waiting thread
	// does not count. Zero lets each worker decide from its own CPU count; see
	// CPUsPerJob.
	Concurrency int

	// Inherit fills the settings left zero — the worker count and scaling,
	// Concurrency, CPUsPerJob or CoresPerJob, FillCPU, the bounds and attempts, retention, Compression,
	// CommitInterval and PreemptAfter — from those the cluster in Dir last ran
	// with. Whatever it starts with is recorded for the next coordinator.
	Inherit bool
	// given names the command-line flags set, kept even when zero.
	given map[string]bool

	// CPUsPerJob is how many CPUs of its own machine a worker gives each thread
	// when Concurrency is zero, so a fleet of mixed machine types fills each by
	// its size: 2 on an 8-CPU machine runs 4 threads. Rounded down, at least one
	// per worker; fractions are fine. Zero means 1.
	CPUsPerJob float64
	// CoresPerJob is CPUsPerJob counting physical cores rather than hardware
	// threads, so a job gets as much of a machine with SMT (two threads a core)
	// as of one without: 1 runs 4 threads on an 8-vCPU n4 and 8 on an 8-vCPU
	// c4a. It takes precedence over CPUsPerJob.
	CoresPerJob float64
	// MemoryPerJob is how many GiB of its machine's memory a worker gives each
	// thread when Concurrency is zero, on top of the CPU share, so a machine runs
	// no more jobs than its memory holds. Zero leaves memory out. A call of an
	// activity declaring more with [flow.WithResources] takes several slots.
	MemoryPerJob float64
	// FillCPU has each worker, when Concurrency is zero, keep changing how many
	// jobs it runs to keep its CPUs full: starting from the per-job settings, it
	// adds a job while all its slots are in use and the CPUs are not full. On
	// Linux, one whose load average is past 120% has a job moved to a worker with
	// a slot free. MemoryPerJob still caps it. Workers in the coordinator's own
	// process keep their size.
	FillCPU bool

	// Prefer is which machine kind a [Kinded] provisioner launches first, given
	// the benchmarks -bench kept for this build: the best value (the default),
	// the fastest, or the cheapest per job-hour.
	Prefer Preference

	// Dir is where the coordinator keeps its durable data. Empty uses
	// ./wings-data in the working directory, kept across restarts so a run
	// resumes; set it to put that state somewhere else. wings.log there keeps
	// wings' warnings and errors, a crash-*.log the crash of a coordinator that
	// died, and a stall-*.txt the goroutines of one whose store stopped answering.
	Dir string

	// UI, when set to a listen address (e.g. "127.0.0.1:8080"), serves a
	// read-only inspection API and web UI for the cluster. Empty leaves it off.
	// A bare port or ":port" or "0.0.0.0:port" binds every interface.
	UI string

	// RetainHistory keeps a forked thread's history after it is joined, instead of
	// dropping it, so a finished run's whole thread tree stays inspectable in the UI.
	// It covers a thread that runs in the coordinator's own process and one placed on
	// a worker alike; by default either is dropped once the thread has returned, its
	// result being recorded in the caller. Off by default.
	RetainHistory bool

	// RetainChannelData keeps a settled activity's shared-channel streams, instead
	// of dropping them when it returns. A receiver records what it took by identity
	// alone and reads the bytes back from the channel's canonical stream, so that
	// stream is the one copy of the channel's values; it is the bulk of the data
	// and is dead once the activity returns — its result is recorded and a replay
	// never re-enters it — so it is dropped by default. Set this to keep it, for
	// replaying a returned activity step by step while debugging.
	RetainChannelData bool

	// LocalSharedBroker, for the [LocalProcess] target, has the worker child
	// processes write into the coordinator's own broker instead of each running
	// its own — no per-worker data and no output copied between brokers, at the
	// cost of no longer rehearsing the remote target's mirror. Ignored by other
	// targets.
	LocalSharedBroker bool

	// JobTimeout bounds a single work function call. Zero means no limit.
	JobTimeout time.Duration

	// ReconnectTimeout is how long a worker may be unreachable before the
	// coordinator gives up on it and redispatches its work. Defaults to 2
	// minutes; negative gives up immediately.
	ReconnectTimeout time.Duration

	// MaxAttempts bounds how many workers one job may be tried on before the
	// coordinator gives up — the bound that turns an unkillable poison-pill job
	// into an error. Defaults to 5; below 1 means one attempt.
	MaxAttempts int

	// Compression is the storage codec for the durable streams this cluster
	// creates — history, channels, and the rest. The zero value uses the default
	// (Zstd); set [CompressionNone] to store uncompressed. See [Compression].
	Compression Compression

	// CommitInterval coalesces the transactional commits of the coordinator and its
	// workers alike: a thread's transaction is held open and its writes — history
	// and channel sends — commit at most once per interval, trading fewer fsyncs
	// for a tail that a crash replays rather than loses. A thread still flushes when
	// it blocks (so a value reaches whoever waits on it), on each heartbeat or
	// checkpoint, and when it ends, so delivery and reported progress stay correct;
	// only work in flight coalesces. Passed to workers as WINGS_COMMIT_INTERVAL. The
	// zero value uses a 1s default; set a negative value to commit every event, so a
	// restart loses nothing at the cost of an fsync per event.
	CommitInterval time.Duration

	// PreemptAfter oversubscribes workers: when more threads are ready than a worker
	// has slots, a running thread that has held its slot this long is preempted at
	// its next checkpoint and reloaded in place, giving a waiting thread a turn — a
	// coarse time-slice for long-lived threads. A thread with no checkpoint is not
	// preemptible until it reaches one. Zero (the default) disables preemption, so a
	// thread runs until it blocks or finishes. Passed to workers as
	// WINGS_PREEMPT_AFTER.
	PreemptAfter time.Duration

	// LogLevel is the lowest level [flow.Context.Logger] records; a line below it
	// writes neither the log stream nor the history marker that dedupes it. Fixed for
	// the life of a run and passed to workers as WINGS_LOG_LEVEL, so a thread filters
	// the same wherever it runs and a replay filters as its first attempt did. The
	// zero value logs Info and above.
	LogLevel slog.Level

	// LogBytes bounds one thread's durable log: past it the oldest whole segments are
	// dropped, so a run's logs stay bounded even though they outlive the history a
	// purge removes. Passed to workers as WINGS_LOG_BYTES. The zero value uses a
	// 32 MiB budget; a negative value keeps every line.
	LogBytes int64

	// Build controls cross-compilation of the worker binary. Used only by [Remote].
	Build BuildConfig

	// P2P, when non-nil, turns on peer-to-peer replication: the cluster's nodes
	// form a durable-streams cluster and hold replicas of one another's streams,
	// so a peer already has the data when a node is lost. It layers on top of
	// Target, which still says where nodes run. Nil is off, leaving the
	// coordinator relay in place.
	P2P *P2P

	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

// P2P configures the peer-to-peer replication mode; set [Config.P2P] to enable
// it. The zero value is valid and uses the defaults.
type P2P struct {
	// ReplicationFactor is how many nodes hold a copy of each stream. Zero uses
	// the default (3); a cluster smaller than this replicates to every node.
	// From 3 up, a write is acknowledged only once two copies hold it, and waits
	// while fewer are in sync; a stream down to its last copy still takes writes.
	ReplicationFactor int

	// OverlayControl and OverlayAuthKey, when set, enrol every node — the
	// coordinator and each worker — onto a hosted Tailscale control plane, so peers
	// behind different NATs form one cluster. OverlayControl is the control plane's
	// URL (it must serve a publicly trusted TLS cert); OverlayAuthKey is a reusable
	// pre-auth key. Empty binds plain TCP on the host network. The CLI fills these
	// from HEADSCALE_URL and HEADSCALE_PRE_AUTH_KEY.
	OverlayControl string
	OverlayAuthKey string
}

// BuildConfig describes how to cross-compile the worker binary for a remote
// machine, since the running process cannot copy itself to a different OS/arch.
type BuildConfig struct {
	// Package to build, resolved against the working directory. Defaults to ".".
	Package string
	// GOOS and GOARCH default to linux/amd64, matching the default machine image.
	GOOS, GOARCH string
	// Tags is passed to -tags.
	Tags string
	// Env is appended to the build environment; use it for CGO_ENABLED or a proxy.
	Env []string
}

func (c *Config) logger() *slog.Logger {
	if c.Logger != nil {
		return c.Logger
	}
	return slog.Default()
}

func (c *Config) reconnect() time.Duration {
	if c.ReconnectTimeout != 0 {
		return c.ReconnectTimeout
	}
	return 2 * time.Minute
}

func (c Config) attempts() int {
	if c.MaxAttempts != 0 {
		return max(c.MaxAttempts, 1)
	}
	return 5
}

// defaultCommitInterval is what an unset CommitInterval resolves to.
const defaultCommitInterval = time.Second

// commitInterval resolves CommitInterval: unset (zero) takes the 1s default, a
// negative value means commit every event (eager), and a positive value is used
// as given. Resolved once on the coordinator, then passed to workers verbatim, so
// an unset env on a worker still means eager rather than re-defaulting.
func (c Config) commitInterval() time.Duration {
	if c.CommitInterval < 0 {
		return 0
	}
	if c.CommitInterval == 0 {
		return defaultCommitInterval
	}
	return c.CommitInterval
}

// defaultLogBytes is the per-thread log budget an unset LogBytes resolves to.
const defaultLogBytes = 32 << 20

// logBytes resolves LogBytes: unset (zero) takes the 32 MiB default, a negative
// value keeps every line (no budget), a positive value is used as given. Resolved on
// the coordinator and passed to workers verbatim, so 0 in the worker env means
// unbounded rather than re-defaulting.
func (c Config) logBytes() int64 {
	if c.LogBytes < 0 {
		return 0
	}
	if c.LogBytes == 0 {
		return defaultLogBytes
	}
	return c.LogBytes
}

func (c *Config) workers() int {
	if c.Workers > 0 {
		return c.Workers
	}
	if c.Target.kind == targetInProcess {
		return 1
	}
	return 2
}

// jobShape is what one job needs of its machine.
type jobShape struct{ cpus, cores, memGB float64 }

func (c Config) jobShape() jobShape { return c.shapeWith(flow.Resources{}) }

// shapeWith is the per-job settings, CoresPerJob over CPUsPerJob, raised to
// what r declares.
func (c Config) shapeWith(r flow.Resources) jobShape {
	s := jobShape{memGB: c.MemoryPerJob}
	if c.CoresPerJob > 0 {
		s.cores = c.CoresPerJob
	} else {
		s.cpus = cmp.Or(max(c.CPUsPerJob, 0), 1)
	}
	return jobShape{cpus: max(s.cpus, r.CPUs), cores: max(s.cores, r.Cores), memGB: max(s.memGB, r.MemoryGB)}
}

// workerSlots is how many jobs a worker on m runs: concurrency when set, else as
// many as the scarcest of m's CPUs, cores and memory holds, at least one.
func workerSlots(concurrency int, s jobShape, m MachineSize) int {
	if concurrency > 0 {
		return concurrency
	}
	n := math.MaxInt
	fit := func(have, need float64) {
		if need > 0 && have > 0 {
			n = min(n, int(math.Floor(have/need+1e-9)))
		}
	}
	fit(float64(m.CPUs), s.cpus)
	fit(float64(m.Cores), s.cores)
	fit(m.MemoryGB, s.memGB)
	if n == math.MaxInt {
		n = m.CPUs
	}
	return max(1, n)
}

// jobsOn is slots, but 0 for a machine whose memory, when known, holds not even
// the largest job an activity declares.
func (c Config) jobsOn(m MachineSize) int {
	if m.MemoryGB > 0 && c.shapeWith(flow.LargestResources()).memGB > m.MemoryGB+1e-9 {
		return 0
	}
	return c.slots(m)
}

// slots is workerSlots by c's settings. An activity declaring more than a slot's
// share takes several; see jobWeight.
func (c Config) slots(m MachineSize) int { return workerSlots(c.Concurrency, c.jobShape(), m) }

// setSlotsEnv tells a worker on another machine how to size itself.
func (c Config) setSlotsEnv(env map[string]string) {
	if c.Concurrency > 0 {
		env[envConcurrency] = strconv.Itoa(c.Concurrency)
		return
	}
	if c.FillCPU {
		env[envFillCPU] = "1"
	}
	s := c.jobShape()
	for k, v := range map[string]float64{envCPUsPerJob: s.cpus, envCoresPerJob: s.cores, envMemPerJob: s.memGB} {
		if v > 0 {
			env[k] = strconv.FormatFloat(v, 'g', -1, 64)
		}
	}
}

// thisMachine is the size of the machine this process runs on.
func thisMachine() MachineSize {
	return MachineSize{CPUs: runtime.NumCPU(), Cores: physicalCores(), MemoryGB: machineMemoryGB()}
}

// localSlots is workerSlots for a worker on this machine.
func (c Config) localSlots() int { return c.slots(thisMachine()) }
