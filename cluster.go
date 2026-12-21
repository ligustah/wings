package wings

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ligustah/durable_streams/broker/client/dsremote"
	"github.com/ligustah/durable_streams/broker/embed"
	"github.com/ligustah/durable_streams/dsclient"
	"github.com/ligustah/durable_streams/dswire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ligustah/wings/flow"
)

// Cluster is a set of running workers and the means to call work functions on
// them. Create one with [Start].
type Cluster struct {
	cfg Config
	log *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// policyCtx is what the autoscaler and the watchdog run under. Stop ends them
	// first, so the fleet no longer changes while it is released.
	policyCtx  context.Context
	stopPolicy context.CancelFunc
	policies   sync.WaitGroup

	dir  string
	kept *keptErrors

	spend spendLedger
	// pulledBytes is what every worker's pull has received, for the runtime log.
	pulledBytes atomic.Int64
	// histories is what the history followers find their streams through.
	histories historyIndex

	// shared is the cluster's own embedded durable-streams instance (no broker,
	// no port), where the coordinator keeps its journal whatever the target. The
	// in-process target runs every worker's streams on it too.
	shared     atomic.Pointer[dsclient.Client]
	sharedOnce sync.Once
	sharedErr  error
	sharedStop func() error
	// sharedUp is set once the embedded instance is running, so a background
	// reclaim can tell there is a home to reclaim from without starting one — a
	// coordinator that never brought its engine up pulled nothing home.
	sharedUp atomic.Bool
	// scaleUpAt is when the fleet keeper may try to add workers again after
	// scaleFails short scale-ups in a row. Only the autoscale goroutine uses them.
	scaleUpAt  time.Time
	scaleFails int
	// releasing is how many retired workers' machines are still being released:
	// out of the fleet, but billing, so still counted against Scaling.Max. Under mu.
	releasing int
	// queued is how long and how deep the queue has been. Only the autoscale
	// goroutine uses it.
	queued queueDepth
	// bootTime is how long the last launch took to bring a worker up. Under mu.
	bootTime time.Duration
	// booting are the machines being brought up, for the UI. Under mu.
	booting []*bootingMachine
	// tearingDown is set once Stop starts taking the workers away; the
	// coordinator's p2p node logs quietly from then.
	tearingDown atomic.Bool
	// heldRetry is set while a placeHeld is scheduled for jobs a worker refused.
	heldRetry atomic.Bool
	// advisedAt is when the concurrency advice was last logged. Guarded by mu.
	advisedAt time.Time
	// engine is the instance itself, for what only the engine can do: pull
	// a worker's transactions. See pull.go. Nil in p2p mode, where the coordinator
	// runs a clustered node instead and store-and-forward is unused.
	engine *embed.InProcess
	// p2p is the coordinator's own node of the replicated cluster, brought up in
	// place of the embedded instance when Config.P2P is set. Its client is shared.
	p2p *p2pNode
	// overlayControl and overlayAuthKey enrol a node onto the hosted tailnet, set
	// when Config.P2P.OverlayControl is on; worker children get them in their
	// environment.
	overlayControl, overlayAuthKey string
	// overlayStop tears the coordinator's own overlay node down; nil when the
	// overlay is off.
	overlayStop func()
	// engineSrv serves the engine on loopback so worker child processes can dial
	// it, for the shared-broker local target. Nil otherwise.
	engineOnce sync.Once
	engineErr  error
	engineSrv  *grpc.Server
	engineAddr string

	// uiSrv serves the inspection API and web UI when Config.UI is set; uiAddr is
	// the address it bound, resolved from Config.UI (which may ask for port 0).
	uiSrv  *http.Server
	uiAddr string
	// inspected is what the UI reads recorded runs through.
	inspected   *inspectionStore
	inspectOnce sync.Once
	// sched is the UI's slot-use picture (sched.go); nil without Config.UI. Set
	// at construction and never replaced, so it is read without mu.
	sched *schedStats
	// streamMetrics is the coordinator engine's stream metrics
	// (stream_metrics.go); nil without Config.UI, set like sched.
	streamMetrics *streamMetrics
	// metrics is the coordinator's own: how threads move and wait.
	metrics *coordMetrics
	// slotsPerWorkerVary says each worker sizes itself, so how much one carries
	// is read off the live ones rather than configured.
	slotsPerWorkerVary bool

	// journal is the coordinator's own durable record, on that same instance.
	// It is the one thing the coordinator keeps for itself rather than for a
	// worker, which is why it is here and not on a workerConn.
	journal *journal
	// openJobs and openRuns are the coordinator's state in DS: every open job's
	// record, which recovery reads (jobstore.go), and every unfinished run (runs.go).
	openJobs *stateStore[jobRecord]
	openRuns *stateStore[runRecord]
	// settings is what the cluster runs with, for the next coordinator (settings.go).
	settings *stateStore[settings]
	// workerStates is what the coordinator decided about each worker (workerstate.go).
	workerStates *stateStore[workerRecord]
	// closedChans is every channel the relay has seen closed (closedchans.go).
	closedChans *stateStore[closedChannel]
	// foldCursors is how far the relay has folded each open channel stream.
	foldCursors *stateStore[foldCursor]

	// images holds the worker to deploy for each platform, once made; imagesMu is
	// held while one is made, so a platform is compiled at most once.
	imagesMu sync.Mutex
	images   map[string]*workerImage

	// machines is the write-ahead record of provisioned machines, so a
	// coordinator that restarts knows what it left running.
	machines *machineLog

	// outputs is one mirror over the whole fleet, keeping a copy of everything
	// jobs write. See output.go. Set once before any worker can run a job, and
	// only read after, so it needs no lock.
	outputs *dsclient.MirrorSetHandle
	// relay merges what runs send on shared channels. See channel.go.
	relay *channelRelay

	// dropped names the output streams being deleted right now, so the mirror
	// declines them rather than starting a copy of something on its way out.
	// Guarded by mu.
	dropped map[string]bool

	// mu guards workers, pending, closed and the mutable workerConn fields. One
	// lock, not per-field atomics, because choosing a worker and charging a job
	// to it must be indivisible against the scaler retiring that same worker.
	mu      sync.Mutex
	workers []*workerConn
	pending map[string]*pendingJob
	// byOrigin indexes outstanding jobs by the workflow call they belong to, so
	// a replayed call rejoins its job rather than starting a second.
	byOrigin map[string]*pendingJob
	// hosted counts the runs this coordinator is running, by name.
	hosted map[string]int
	// ranAs remembers, per workflow call, the last job that ran it, kept past the
	// job being forgotten: a thread of run code dispatched later needs that
	// ancestor's history to replay through. Recorded only under RetainHistory, since
	// otherwise the ancestor's history is dropped on settle and the entry would lead
	// nowhere — so a run without RetainHistory grows this not at all. In memory only.
	ranAs  map[string]string
	closed bool
	// coordOut is the transactional producer of each coordinator thread in flight,
	// keyed by "<run>/<thread>", so its history and the shared-channel outboxes it
	// writes commit together. Dropped when the run finishes (see coordOutputsFor,
	// finishRun).
	coordOut map[string]*coordOutputs

	// epoch identifies this coordinator run and is part of every name it mints,
	// so a restarted coordinator never reuses a name whose durable stream already
	// has a read position. Deliberately not stored — its purpose is to differ.
	epoch string

	nextID  atomic.Uint64
	nextSeq atomic.Uint64
}

// workerConn is one worker as the coordinator sees it: a connection to its
// broker, its two streams, and whatever resource has to be released when it
// goes away.
type workerConn struct {
	id     string
	client *dsclient.Client
	// remote reaches the worker's own broker for its finished transactions,
	// which the client above cannot. Nil in process. See pull.go.
	remote *dsremote.Client
	pulled *pullMeter // set with remote
	// addr is where remote was dialed, for the pull's own connection.
	addr    string
	jobs    *dsclient.Stream[jobEnvelope]
	results *dsclient.Stream[resultEnvelope]
	// control carries the coordinator's word about a job already here: stop it,
	// or here is a call's answer.
	control *dsclient.Stream[controlEnvelope]
	// nested is the queue of calls made by jobs, taken off regardless of the job
	// queue's depth. See nested.go.
	nested *dsclient.Stream[jobEnvelope]

	// beats is progress from jobs still running here, read on its own goroutine
	// since it concerns unfinished jobs.
	beats *dsclient.Stream[beatEnvelope]
	// beatsFrom is where following beats begins: the stream's end before this
	// worker could be given anything.
	beatsFrom int64

	// ownsClient is false for an in-process worker, whose backend the node
	// closes; closing it twice takes the broker down under the rest of the process.
	ownsClient bool

	node    *workerNode // in-process only; shares the cluster engine, owns nothing
	p2p     *p2pNode    // in-process p2p only: this worker's own node of the cluster
	proc    *os.Process // local-process only
	dir     string      // local-process only: the child's broker directory
	machine Machine     // remote only
	// machineGone is whether close deleted machine.
	machineGone bool

	// lease is the machine's identity in the coordinator's own record. Empty
	// for a worker that is not a machine.
	lease string

	// exited closes when an observable worker (a child process) has stopped,
	// separating "gone" from merely "unreachable" — a dropped remote connection
	// waits out the reconnect window instead. Nil when liveness cannot be observed.
	exited chan struct{}

	// mirror copies this worker's results onto the coordinator's own durable
	// streams, and holds the offset to resume reading from.
	mirror *mirror

	// submits is the way onto this worker's queue (submit.go): jobs arriving
	// together go in one append, counted by appends.
	submits chan submission
	appends atomic.Int64

	// pushes maps a shared channel's normalized stream suffix (streamPart of its id)
	// to the cancel that stops copying it onto this worker, so a retired channel's
	// push is torn down rather than left mirroring a deleted stream for the worker's
	// life. Keyed by the suffix, not the raw id, so the two push callers dedupe and
	// dropChannelData can find it. Guarded by Cluster.mu.
	pushes map[string]context.CancelFunc
	// consumePushes is the same for a channel's consume stream, copied onto the
	// worker that writes the channel. Guarded by Cluster.mu.
	consumePushes map[string]context.CancelFunc
	// blobPushes names the blobs, by hash, copied onto this worker because it
	// asked for them. Guarded by Cluster.mu.
	blobPushes map[string]bool

	// ctx bounds every goroutine of this worker, so retiring one while the
	// cluster runs on releases its resources without a goroutine still reading
	// them. wg is how close waits for them.
	ctx  context.Context
	stop context.CancelFunc
	wg   sync.WaitGroup

	// Guarded by Cluster.mu. blocked is how many inflight jobs have a thread
	// waiting; inflight minus blocked is the worker's load.
	inflight int
	blocked  int
	draining bool
	// boot is how long the worker took to come up, zero when not timed.
	boot      time.Duration
	idleSince time.Time
	joined    time.Time
	// shedAt is when this worker may next be asked to hand back attempts it has
	// no slot for. Guarded by Cluster.mu.
	shedAt time.Time
	// vacating says the worker is being emptied so it can be retired: nothing
	// is placed on it while another worker can take it (pack.go). Guarded by
	// Cluster.mu.
	vacating bool
	// packSince is since when the other workers have had room for this one's
	// threads, zero while they do not. Guarded by Cluster.mu.
	packSince time.Time
	// stats is the worker's latest report of its own resource use; nil until one.
	stats *workerStats
	// metrics is the worker's latest collection of metrics, prevMetrics the one
	// before. Guarded by Cluster.mu.
	metrics, prevMetrics *metricsBatch
	trends               workerTrends
	// reports are its reports within adviceWindow, and advice what they say of
	// its concurrency; nil while it looks right.
	reports []workerStats
	advice  *concurrencyAdvice

	// dead is set by the worker's tail goroutine, which does not hold Cluster.mu.
	dead atomic.Bool
}

// available reports whether new work may be sent here. Call with Cluster.mu.
func (w *workerConn) available() bool { return !w.draining && !w.dead.Load() }

// load is how many jobs are running here, as opposed to waiting. Call with
// Cluster.mu.
func (w *workerConn) load() int { return w.inflight - w.blocked }

// gone reports whether this worker is lost or shutting down, so a failed call to
// it says nothing about what is left on it: its storage goes with it.
func (w *workerConn) gone() bool { return w.dead.Load() || w.ctx.Err() != nil || w.hasExited() }

// hasExited reports whether this worker is observably gone, as opposed to
// merely unreachable.
func (w *workerConn) hasExited() bool {
	if w.exited == nil {
		return false
	}
	select {
	case <-w.exited:
		return true
	default:
		return false
	}
}

type pendingJob struct {
	job    jobEnvelope
	worker *workerConn
	// placed says the job has been put on a worker at least once; one held for
	// want of a worker has never run, so placing it later is not a retry.
	placed bool
	// ran is which worker each attempt was sent to, so the one worker holding an
	// abandoned attempt's output is the one asked to delete it.
	ran map[int]*workerConn
	// mirrorFrom is, by attempt, where on its worker's mirror the attempt's result
	// can first appear, so a recovery need not read what came before.
	mirrorFrom map[int]int64

	// done closes once when the job has an outcome; a channel, not a value, since
	// a retried workflow can rejoin a call and a job may have several waiters.
	done chan struct{}
	res  resultEnvelope
	once sync.Once
	// waiters counts who is still interested; the last to give up abandons the job.
	waiters int
	// origin is the larger work this job is a step of, kept so a redispatch or
	// failure records against the right run after the caller's context is gone.
	origin flow.Origin

	// bounds declared on the function, read once at submit.
	bounds flow.Bounds

	// The calls this job makes when it is a run (nested.go): followed is which
	// attempts' histories are being read, children the calls not yet answered,
	// answers every answer by call position so a replayed call is not re-run.
	followed map[int]bool
	children int
	answers  map[string]resultEnvelope
	// blocked says the worker reported a thread of this job waiting.
	blocked bool
	// evicted says the worker dropped a channel-waiter's footprint but still owns
	// it and will reload it in place; the job stays blocked on its worker. A hook
	// for the coordinator to relocate or preempt it later.
	evicted bool
	// yield is set while the job is off every worker by its own choice. See yield.go.
	yield *yieldEnvelope
	// consumeBase is the channel's consumed count when a send unloaded, so the job
	// is woken only once a later consume frees room it had not already seen.
	consumeBase uint64
	// recovered says a restarted coordinator took this job from its journal;
	// incomplete says nothing has forked it in this process yet, so it has no input.
	recovered  bool
	incomplete bool
	// since is when the current attempt was dispatched, started when the worker
	// began it, beat when it last reported progress. The work's bounds run from
	// started, not since, so time queued is not charged to the work.
	since   time.Time
	started time.Time
	beat    time.Time
	// left is the worker the job last ran on while it has none, so its next
	// placement can tell a move to another machine from a return. moves counts
	// those moves; moveReason is why the job was last placed, empty for its
	// first dispatch.
	left       *workerConn
	moves      int
	moveReason string
	// stateBytes is the size of the history a move would have the next worker
	// replay, as read on its way home; it only grows. historyAt is when its
	// history last grew, so a running attempt moved now loses what it did since.
	stateBytes int64
	historyAt  time.Time
	// wait is what the job's thread reported waiting on, while blocked.
	wait string
	// weight is how many of its worker's slots the job was charged; see
	// jobWeight.
	weight int
	// askedBack is when its worker was last asked to hand the job back (pack.go).
	askedBack time.Time
	// checkpoint is the last progress reported, handed to the next attempt, and
	// checkpointAt when it came.
	checkpoint   []byte
	checkpointAt time.Time
	// report is the last [flow.Report] the job made, kept across moves until
	// the next attempt reports, and pace how fast it has been advancing.
	report *flow.Report
	pace   pace
	// channels are the shared channels this job's last run received from, read
	// once when a lost worker's jobs are redispatched so the retry can prefer a
	// peer that still leads the channel data. Set and read under mu; p2p only.
	channels []string
	// infraMoves is how many of this job's moves were caused by losing the node
	// under it (unreachable, machine gone, preempted) rather than by the job. It
	// raises the give-up ceiling one-for-one so infrastructure loss resumes from
	// the checkpoint without ever spending the job's attempt budget.
	infraMoves int
}

// overdue reports whether a job has run out of time and which bound it hit, so
// each gets its own remedy. A job not yet begun is measured against the start
// bound alone. Call with mu held.
func (p *pendingJob) overdue(now time.Time) (stuck bool, tooSlow bool) {
	if p.started.IsZero() {
		if p.bounds.Start > 0 && !p.since.IsZero() && now.Sub(p.since) > p.bounds.Start {
			stuck = true
		}
		return stuck, false
	}
	if p.bounds.Timeout > 0 && now.Sub(p.started) > p.bounds.Timeout {
		tooSlow = true
	}
	// A job waiting on a thread it forked or on a channel, or one a worker has
	// evicted to reload in place, is not stuck; its total bound still runs.
	if p.bounds.Heartbeat > 0 && p.children == 0 && !p.blocked && !p.evicted {
		last := p.beat
		if last.IsZero() {
			last = p.started
		}
		if now.Sub(last) > p.bounds.Heartbeat {
			stuck = true
		}
	}
	return stuck, tooSlow
}

// Start brings up the workers described by cfg. In a worker process it never
// returns: the binary serves work until shutdown, so code after it is
// coordinator-only. See the package doc.
func Start(ctx context.Context, cfg Config) (*Cluster, error) {
	log := cfg.logger()

	if isWorkerProcess() {
		err := runWorkerProcess(ctx, log)
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Error("wings: worker exiting", "err", err)
			os.Exit(1)
		}
		os.Exit(0)
	}

	asked := cfg
	cfg, slotsPerWorkerVary, err := settle(asked)
	if err != nil {
		return nil, err
	}

	streamCompression = cfg.Compression.resolve()
	logLevel = cfg.LogLevel
	logBudgetBytes = cfg.logBytes()

	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	policyCtx, stopPolicy := context.WithCancel(runCtx)
	c := &Cluster{
		cfg:                cfg,
		slotsPerWorkerVary: slotsPerWorkerVary,
		log:                log,
		ctx:                runCtx,
		cancel:             cancel,
		policyCtx:          policyCtx,
		stopPolicy:         stopPolicy,
		pending:            map[string]*pendingJob{},
		byOrigin:           map[string]*pendingJob{},
		hosted:             map[string]int{},
		ranAs:              map[string]string{},
		epoch:              newEpoch(),
	}
	if cfg.UI != "" {
		c.sched = newSchedStats()
		c.streamMetrics = newStreamMetrics()
	}
	if m, err := newCoordMetrics(); err != nil {
		log.Warn("wings: coordinator metrics are off", "err", err)
	} else {
		c.metrics = m
	}

	c.dir = cfg.Dir
	if c.dir == "" {
		c.dir = defaultDataDir
	}
	if err := os.MkdirAll(c.dir, 0o755); err != nil {
		cancel()
		return nil, fmt.Errorf("wings: data dir: %w", err)
	}
	log, c.kept = keepErrors(c.dir, log)
	c.log = log
	started := false
	defer func() {
		if !started {
			c.kept.close()
		}
	}()

	// Opened before any worker exists, so the record starts at the run's start.
	client, err := c.sharedClient()
	if err != nil {
		cancel()
		return nil, err
	}
	if c.journal, err = openJournal(ctx, client, log, c.epoch); err != nil {
		cancel()
		_ = c.closeShared()
		return nil, err
	}
	if c.machines, err = c.openMachineLog(ctx); err != nil {
		cancel()
		c.journal.close()
		_ = c.closeShared()
		return nil, err
	}
	if c.openJobs, err = openStateStore(ctx, client, log, jobStateStream, settledJob); err == nil {
		c.openRuns, err = openStateStore(ctx, client, log, runStateStream, endedRun)
	}
	if err == nil {
		c.settings, err = openStateStore(ctx, client, log, configStateStream, noSettings)
	}
	if err == nil {
		c.workerStates, err = openStateStore(ctx, client, log, workerStateStream, goneWorker)
	}
	if err == nil {
		c.closedChans, err = openStateStore(ctx, client, log, closedChanStream, goneChannel)
	}
	if err == nil {
		c.foldCursors, err = openStateStore(ctx, client, log, foldCursorStream, goneCursor)
	}
	if err == nil && asked.Inherit {
		var last []settings
		if last, err = c.settings.latest(ctx); err == nil && len(last) > 0 {
			asked.inherit(last[len(last)-1], asked.given)
			if cfg, slotsPerWorkerVary, err = settle(asked); err == nil {
				c.cfg, c.slotsPerWorkerVary = cfg, slotsPerWorkerVary
				streamCompression = cfg.Compression.resolve()
			}
		}
	}
	if err != nil {
		cancel()
		c.journal.close()
		c.openJobs.close()
		c.openRuns.close()
		c.settings.close()
		c.workerStates.close()
		c.closedChans.close()
		c.foldCursors.close()
		_ = c.closeShared()
		return nil, err
	}
	c.settings.put(settingsOf(asked))
	if sized, ok := cfg.Target.prov.(JobSized); ok {
		sized.SizeJobs(cfg.jobsOn)
	}
	if k, ok := cfg.Target.prov.(Kinded); ok {
		c.rankByBenchmarks(k)
	}

	c.journal.record(journalEntry{Kind: journalClusterStart})

	// fail undoes everything brought up so far — goroutines, workers (released so
	// their leases close), then the record and engine — on one path.
	looked := false
	fail := func(err error, workers []*workerConn) (*Cluster, error) {
		// Said now: releasing the machines can take minutes.
		c.log.Error("wings: could not start; releasing what came up", "err", err)
		cancel()
		// Before reattach this start has made nothing, and what a previous one left
		// is for the next to resume.
		if looked {
			if rerr := c.releaseFleet(context.WithoutCancel(ctx), workers, true); rerr != nil {
				c.log.Error("wings: releasing what came up", "err", rerr)
			}
		}
		c.wg.Wait()
		c.journal.close()
		c.openJobs.close()
		c.openRuns.close()
		c.settings.close()
		c.workerStates.close()
		c.closedChans.close()
		c.foldCursors.close()
		_ = c.closeShared()
		if c.uiSrv != nil {
			_ = c.uiSrv.Close()
		}
		return nil, err
	}

	// Before provisioning, which can take minutes, so a slow or failing start can
	// be watched.
	if cfg.UI != "" {
		if err := c.startUI(cfg.UI); err != nil {
			return fail(err, nil)
		}
	}

	c.startChannelRelay()
	// The output mirror only pushes a channel's value stream to a reader's worker;
	// in p2p the reader follows the replicated stream directly, so there is nothing
	// to push.
	if c.cfg.P2P == nil {
		if err := c.startOutputMirror(); err != nil {
			return fail(err, nil)
		}
	}

	// Before provisioning: recover whatever a previous coordinator left running
	// and still billing, so those machines count towards the number wanted and a
	// restart does not double the cluster.
	looked = true
	workers, err := c.reattach(ctx)
	if err != nil {
		return fail(err, nil)
	}
	if err := c.restoreWorkers(ctx, workers); err != nil {
		return fail(err, workers)
	}
	// And its outstanding jobs, before any worker is read, so an arriving result
	// finds its job.
	if err := c.recoverJobs(ctx, workers); err != nil {
		return fail(err, workers)
	}

	wanted := cfg.Scaling.initialWorkers(cfg.workers())
	if n := wanted - len(workers); n > 0 {
		// Best effort: start on whatever came up and let the fleet keeper bring the
		// rest up in the background. Only with no machine at all is it worth
		// waiting, and then only for startGrace: a cloud's capacity comes and goes.
		fresh, err := c.launch(ctx, n)
		giveUp := time.Now().Add(startGrace)
		for err != nil && cfg.Target.kind == targetRemote && len(workers)+len(fresh) == 0 && time.Now().Before(giveUp) {
			log.Warn("wings: no worker came up; trying again", "err", err)
			if !sleepCtx(ctx, startRetry) {
				break
			}
			fresh, err = c.launch(ctx, n)
		}
		workers = append(workers, fresh...)
		if len(workers) == 0 {
			return fail(err, nil)
		}
		if err != nil {
			log.Warn("wings: starting with fewer workers than asked; the rest are brought up in the background",
				"up", len(workers), "wanted", wanted, "err", err)
		}
	}
	for _, w := range workers {
		c.adopt(w)
	}

	for _, run := range []func(){c.watchdog, c.autoscale} {
		c.policies.Add(1)
		c.wg.Go(func() {
			defer c.policies.Done()
			run()
		})
	}
	if cfg.Scaling.fixed() {
		log.Info("wings: cluster ready", "workers", len(workers), "target", cfg.Target.kind)
	} else {
		log.Info("wings: cluster ready", "workers", len(workers), "target", cfg.Target.kind,
			"autoscale", fmt.Sprintf("%d..%d", cfg.Scaling.Min, cfg.Scaling.Max))
	}
	started = true
	return c, nil
}

// releaseFleet releases workers, then deletes whatever else exists for a lease
// still open in the machine log, whether or not this coordinator holds it. Call
// it once nothing can launch another machine.
func (c *Cluster) releaseFleet(ctx context.Context, workers []*workerConn, record bool) error {
	var leases []string
	if _, ok := c.cfg.Target.prov.(Releaser); ok {
		// Read first: in p2p the workers hold the log's replicas.
		readCtx, cancel := context.WithTimeout(ctx, teardownGrace)
		open, err := c.machines.outstanding(readCtx)
		cancel()
		if err != nil {
			c.log.Error("wings: could not read which machines were asked for; deleting only those in use", "err", err)
			for _, w := range workers {
				if w.lease != "" {
					open = append(open, w.lease)
				}
			}
		}
		leases = open
	}

	// All at once: releasing a cloud machine can take most of a minute, and a
	// whole fleet in sequence would be a long, still-billing wait.
	errs := make([]error, len(workers))
	var releases sync.WaitGroup
	for i, w := range workers {
		releases.Go(func() {
			errs[i] = c.releaseWorker(ctx, w, record)
		})
	}
	releases.Wait()

	gone := map[string]bool{}
	for _, w := range workers {
		gone[w.lease] = w.machineGone
	}
	leases = slices.DeleteFunc(leases, func(l string) bool { return gone[l] })
	if len(leases) > 0 {
		c.log.Info("wings: deleting whatever is left of machines asked for but not in use", "leases", len(leases))
	}
	if err := c.releaseLeases(ctx, leases, record); err != nil {
		errs = append(errs, fmt.Errorf("%w; the next start over this directory tries again", err))
	}
	return errors.Join(errs...)
}

// releaseWorker closes a worker and its machine's lease together — anything
// taking a worker out of service goes through here. The lease closes only once
// the machine is gone, so a crash or a failed delete errs towards looking for a
// machine that no longer exists rather than one that bills unwatched.
func (c *Cluster) releaseWorker(ctx context.Context, w *workerConn, record bool) error {
	c.workerStates.remove(w.id)
	err := w.close(ctx)
	c.spend.releasedLease(w.lease, time.Now())
	c.dropWorkerStreams(ctx, w)
	if w.lease == "" || !record || !w.machineGone {
		return err
	}
	// Bounded like the journal's final flush, and best effort: recording the release
	// routes to machineStream's leader, which at shutdown can be a peer that is also
	// gone, so an unbounded append would hang Stop. A missed release is reconciled
	// from the cloud on restart, so a failure is logged, not returned — an otherwise
	// clean shutdown should not report failure over a lost note.
	relCtx, cancel := context.WithTimeout(ctx, teardownGrace)
	defer cancel()
	if werr := c.machines.write(relCtx, machineRecord{
		Kind: machineReleased, Lease: w.lease, Worker: w.id,
	}); werr != nil {
		c.log.Warn("wings: could not record a worker's release", "worker", w.id, "err", werr)
	}
	return err
}

// dropWorkerStreams removes what a worker that is not coming back left on the
// coordinator's storage. Streams are named per worker and names are never reused,
// so on a persistent Dir they would otherwise accumulate across autoscale cycles.
// Best effort: what cannot be removed is a leak, not a failure to stop.
func (c *Cluster) dropWorkerStreams(ctx context.Context, w *workerConn) {
	client, err := c.sharedClient()
	if err != nil {
		return
	}
	// Bounded, because this must never wedge Stop: in p2p these deletes route to
	// each stream's partition leader, which for a lost worker's own streams can be
	// a peer that is also gone, so an unbounded delete would block shutdown forever
	// against an unreachable leader. A stream left behind is a leak, not a failure.
	ctx, cancel := context.WithTimeout(ctx, teardownGrace)
	defer cancel()
	var names []string
	if c.cfg.P2P == nil {
		names = append(names, mirrorStreamFor(w.id))
	}
	// The worker's own streams: in p2p they are cluster streams the coordinator
	// can delete through its routing client even though the worker held them; in
	// the shared/in-process case they live on the coordinator's client too.
	if c.cfg.P2P != nil || w.client == client {
		names = append(names, jobStreamFor(w.id), resultStreamFor(w.id), beatStreamFor(w.id), controlStreamFor(w.id), nestedStreamFor(w.id))
	}
	for _, name := range names {
		if err := dropStream(ctx, client, name); err != nil {
			c.log.Warn("wings: could not remove a gone worker's stream", "worker", w.id, "stream", name, "err", err)
		}
	}
	if w.dir != "" {
		if err := os.RemoveAll(w.dir); err != nil {
			c.log.Warn("wings: could not remove a gone worker's directory", "worker", w.id, "dir", w.dir, "err", err)
		}
	}
}

// adopt puts a freshly launched worker into service and starts tailing it.
func (c *Cluster) adopt(w *workerConn) {
	// Beats are followed from the stream's end: older ones concern jobs no
	// longer outstanding. Measured now, while nothing can be sent here yet.
	if info, err := w.beats.Info(c.ctx); err != nil {
		if c.ctx.Err() == nil {
			c.log.Warn("wings: cannot find the end of a worker's heartbeats; following from the start",
				"worker", w.id, "err", err)
		}
	} else {
		w.beatsFrom = info.Newest + 1
	}

	c.mu.Lock()
	w.idleSince = time.Now()
	w.joined = w.idleSince
	c.workers = append(c.workers, w)
	c.mu.Unlock()

	c.journal.record(journalEntry{Kind: journalWorkerUp, Worker: w.id})

	// Counted twice: on the worker so close waits for its loops, on the cluster
	// so Stop waits for all of them.
	loop := func(run func(*workerConn)) {
		c.wg.Add(1)
		w.wg.Go(func() {
			defer c.wg.Done()
			run(w)
		})
	}
	loop(c.tail)
	loop(c.tailBeats)
	loop(c.submitter)
	loop(c.pull)
	loop(c.watchMachine)

	// So the mirror keeps this worker's output at once, not after a discovery pass.
	c.pokeOutputs()

	c.mu.Lock()
	inherited := false
	for _, p := range c.pending {
		if p.recovered && p.worker == w {
			inherited = true
			break
		}
	}
	c.mu.Unlock()
	if inherited {
		c.askReport(w)
	}

	c.placeHeld()
}

// placeHeld sends jobs that were waiting for a worker, now that one has arrived.
func (c *Cluster) placeHeld() {
	var held []*pendingJob
	c.mu.Lock()
	for _, p := range c.pending {
		// Skip a job waiting by choice (yield), or with nothing to send or do.
		if p.worker == nil && p.yield == nil && !p.incomplete && !p.finished() {
			held = append(held, p)
		}
	}
	c.mu.Unlock()
	if len(held) == 0 {
		return
	}
	c.log.Info("wings: a worker arrived; placing the jobs that were waiting for one", "jobs", len(held))
	for _, p := range held {
		c.moveJob(p, "a worker arrived", "", false)
	}
}

// heldRetryAfter is how long a job a worker refused waits before it is placed
// again, when that worker is the only one.
const heldRetryAfter = time.Second

// placeHeldSoon runs placeHeld once heldRetryAfter has passed, at most one
// pending at a time.
func (c *Cluster) placeHeldSoon() {
	if !c.heldRetry.CompareAndSwap(false, true) {
		return
	}
	c.wg.Go(func() {
		select {
		case <-c.ctx.Done():
			c.heldRetry.Store(false)
		case <-time.After(heldRetryAfter):
			c.heldRetry.Store(false)
			c.placeHeld()
		}
	})
}

// launch brings up n workers for the configured target.
func (c *Cluster) launch(ctx context.Context, n int) ([]*workerConn, error) {
	began := time.Now()
	boot := c.beginBoot(n)
	defer c.endBoot(boot)
	workers, err := c.launchOn(ctx, n, boot)
	if len(workers) > 0 {
		c.mu.Lock()
		c.bootTime = time.Since(began)
		for _, w := range workers {
			w.boot = c.bootTime
			c.noteWorkerLocked(w)
		}
		c.mu.Unlock()
	}
	return workers, err
}

func (c *Cluster) launchOn(ctx context.Context, n int, boot []*bootingMachine) ([]*workerConn, error) {
	if c.cfg.P2P != nil {
		switch c.cfg.Target.kind {
		case targetInProcess:
			return c.launchP2P(ctx, n)
		case targetLocalProcess:
			return c.launchP2PLocal(ctx, n)
		case targetRemote:
			return c.launchRemote(ctx, n, boot)
		default:
			return nil, fmt.Errorf("wings: unknown target %d", c.cfg.Target.kind)
		}
	}
	switch c.cfg.Target.kind {
	case targetInProcess:
		return c.launchInProcess(ctx, n)
	case targetLocalProcess:
		return c.launchLocalProcess(ctx, n)
	case targetRemote:
		return c.launchRemote(ctx, n, boot)
	default:
		return nil, fmt.Errorf("wings: unknown target %d", c.cfg.Target.kind)
	}
}

// workerID mints a name unique for the cluster's life; a reused name would make
// two workers share a transactional id and fence the live one.
func (c *Cluster) workerID(prefix string) string {
	return fmt.Sprintf("%s-%s-%d", prefix, c.epoch, c.nextSeq.Add(1)-1)
}

// startGrace bounds how long Start keeps trying when no worker comes up at all,
// and startRetry how long it waits between tries. Vars so tests can shorten them.
var (
	startGrace = 5 * time.Minute
	startRetry = 15 * time.Second
)

// Bounds on waiting for a worker's cluster streams to become addressable during
// p2p bring-up.
const (
	streamPlacementTimeout = 60 * time.Second
	streamPlacementPoll    = 200 * time.Millisecond
)

// awaitPlacement retries open while it reports the stream not placed yet: in p2p
// bring-up the coordinator can reach a joining worker's stream before its
// placement has propagated over the overlay. Bounded by ctx; a stream never
// placed fails with the last not-placed error.
func awaitPlacement(ctx context.Context, open func() error) error {
	for {
		err := open()
		if err == nil || !errors.Is(err, dswire.ErrStreamNotPlacedYet) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(streamPlacementPoll):
		}
	}
}

// connect wires a worker's streams onto a backend the coordinator can reach —
// the one function every target funnels through.
func (c *Cluster) connect(id string, client *dsclient.Client, owns bool) (*workerConn, error) {
	w := &workerConn{id: id, client: client, ownsClient: owns,
		submits: make(chan submission, submitBatch)}
	w.ctx, w.stop = context.WithCancel(c.ctx)

	octx, cancel := context.WithTimeout(c.ctx, streamPlacementTimeout)
	defer cancel()

	open := func(name string, into func() error) error {
		if err := awaitPlacement(octx, into); err != nil {
			return fmt.Errorf("wings: open %s on worker %s: %w", name, id, err)
		}
		return nil
	}

	var err error
	if err = open(jobStreamFor(id), func() (e error) { w.jobs, e = client.OpenStream[jobEnvelope](jobStreamFor(id)); return }); err != nil {
		return nil, err
	}
	if err = open(resultStreamFor(id), func() (e error) { w.results, e = client.OpenStream[resultEnvelope](resultStreamFor(id)); return }); err != nil {
		return nil, err
	}
	if err = open(beatStreamFor(id), func() (e error) { w.beats, e = client.OpenStream[beatEnvelope](beatStreamFor(id)); return }); err != nil {
		return nil, err
	}
	if err = open(controlStreamFor(id), func() (e error) { w.control, e = client.OpenStream[controlEnvelope](controlStreamFor(id)); return }); err != nil {
		return nil, err
	}
	if err = open(nestedStreamFor(id), func() (e error) { w.nested, e = client.OpenStream[jobEnvelope](nestedStreamFor(id)); return }); err != nil {
		return nil, err
	}
	// In p2p mode the worker's result stream is already replicated across the
	// cluster, so the coordinator reads it directly and keeps no store-and-forward
	// copy; recovery reads the result streams themselves. See tail and recover.go.
	if c.cfg.P2P == nil {
		if w.mirror, err = c.openMirror(c.ctx, id); err != nil {
			return nil, err
		}
	}
	return w, nil
}

// connectBackend is connect for a backend the coordinator owns outright — the
// out-of-process targets, whose client dies with the worker.
func (c *Cluster) connectBackend(id, addr string, backend dswire.Backend, pulled *pullMeter) (*workerConn, error) {
	w, err := c.connect(id, dsclient.Wrap(backend), true)
	if err != nil {
		return nil, err
	}
	if r, ok := backend.(*dsremote.Client); ok {
		w.remote, w.pulled, w.addr = r, pulled, addr
	}
	return w, nil
}

// boundsOf is what a function declared about itself, or nothing for one this
// binary does not define.
func boundsOf(name string) flow.Bounds {
	b, _ := flow.BoundsOf(name)
	return b
}

// sharedClient is the cluster's own embedded durable-streams instance — home to
// the journal, the machine record and the copies of what jobs write — created on
// first use and torn down by [Cluster.Stop]. The in-process target runs its
// workers on it too.
func (c *Cluster) sharedClient() (*dsclient.Client, error) {
	c.sharedOnce.Do(func() {
		dir := filepath.Join(c.dir, "engine")
		if c.cfg.P2P != nil {
			peerAddr, raftAddr, err := coordinatorAddrs(dir)
			if err != nil {
				c.sharedErr = fmt.Errorf("wings: p2p coordinator addresses: %w", err)
				return
			}
			cfg := p2pNodeConfig{
				id:       coordinatorID,
				dir:      dir,
				peerAddr: peerAddr,
				raftAddr: raftAddr,
				// Form the cluster only the first time; a restart over the same Dir
				// resumes the raft state it left, and bootstrapping again would form
				// a second cluster that believes it is the whole thing.
				bootstrap:         !clusterStateExists(dir),
				replicationFactor: c.cfg.P2P.ReplicationFactor,
				// The coordinator is the durable tier: it carries the role label and
				// taint, stamps every stream's placement, and evicts a broker gone
				// past the reconnect window so repair restores the copies it held.
				labels:             coordinatorLabels,
				taints:             coordinatorTaints,
				placementFor:       streamPlacement,
				replaceFencedAfter: c.cfg.reconnect(),
				log:                c.log,
				quiet:              &c.tearingDown,
			}
			if c.streamMetrics != nil {
				cfg.metrics = c.streamMetrics
			}
			if c.cfg.P2P.OverlayControl != "" {
				if err := c.joinOverlay(dir, &cfg); err != nil {
					c.sharedErr = err
					return
				}
			}
			node, err := startP2PNode(c.ctx, cfg)
			if err != nil {
				if c.overlayStop != nil {
					c.overlayStop()
				}
				c.sharedErr = fmt.Errorf("wings: start p2p coordinator node in %s: %w", dir, err)
				return
			}
			if err := node.awaitReady(c.ctx); err != nil {
				node.close()
				if c.overlayStop != nil {
					c.overlayStop()
				}
				c.sharedErr = fmt.Errorf("wings: p2p coordinator node not ready: %w", err)
				return
			}
			c.p2p = node
			c.shared.Store(node.client)
			c.sharedStop = func() error {
				node.close()
				if c.overlayStop != nil {
					c.overlayStop()
				}
				return nil
			}
			c.sharedUp.Store(true)
			return
		}
		inproc := embed.InProcessConfig{Dir: dir, Logger: streamLogger(c.log)}
		if c.streamMetrics != nil {
			inproc.Metrics = c.streamMetrics
		}
		b, err := embed.StartInProcess(inproc)
		if err != nil {
			c.sharedErr = fmt.Errorf("wings: start embedded streams in %s: %w", dir, err)
			return
		}
		c.shared.Store(dsclient.Wrap(b.Client()))
		c.sharedStop = b.Close
		c.engine = b
		c.sharedUp.Store(true)
	})
	if c.sharedErr != nil {
		return nil, c.sharedErr
	}
	client := c.shared.Load()
	if client == nil {
		return nil, errEngineReleased
	}
	return client, nil
}

// errEngineReleased reports that Stop has already released the engine.
var errEngineReleased = errors.New("wings: the cluster has stopped and released its engine")

// coordinatorID is the cluster id of the coordinator's own node in p2p mode.
const coordinatorID = "coordinator"

// serveEngine serves the coordinator's engine on loopback so worker child
// processes can dial it, for the shared-broker local target. Served once; the
// address is stable for the cluster's life.
func (c *Cluster) serveEngine() (string, error) {
	if _, err := c.sharedClient(); err != nil {
		return "", err
	}
	c.engineOnce.Do(func() {
		srv, lis, err := serveBroker(c.engine.Service(), "127.0.0.1:0", c.log, nil)
		if err != nil {
			c.engineErr = err
			return
		}
		c.engineSrv, c.engineAddr = srv, lis.Addr().String()
	})
	return c.engineAddr, c.engineErr
}

// closeShared releases the embedded instance, once every worker that reads
// through it is gone.
func (c *Cluster) closeShared() error {
	if c.sharedStop == nil {
		return nil
	}
	// The client wraps the engine's backend, which Close also releases; only one may.
	stop := c.sharedStop
	c.sharedStop = nil
	c.shared.Store(nil)
	c.sharedUp.Store(false)
	// Bound the release: a p2p node's raft or overlay Close can block indefinitely
	// against a peer whose machine is gone, and the coordinator must still exit.
	// Abandoning the goroutine is safe — the process is shutting down.
	done := make(chan error, 1)
	go func() { done <- stop() }()
	select {
	case err := <-done:
		return err
	case <-time.After(shutdownGrace):
		return fmt.Errorf("wings: shared engine did not release within %s; abandoning it so shutdown completes", shutdownGrace)
	}
}

// shutdownGrace bounds releasing the shared engine at [Cluster.Stop], so a raft or
// overlay Close blocked on an unreachable peer cannot hang the coordinator's exit.
const shutdownGrace = 20 * time.Second

// teardownGrace bounds a best-effort cluster write during [Cluster.Stop] — dropping
// a gone worker's streams, recording its release — so an op routed to a partition
// leader that is also gone cannot hang shutdown. A skipped one is a leak or a lost
// note (recovery reconciles machines from the cloud), not a reason to hang.
const teardownGrace = 15 * time.Second

// tail mirrors a worker's results onto the coordinator's streams and delivers
// them, until the cluster stops or the worker is genuinely gone — a transient
// read failure is not death, since the worker's queue survives a dropped connection.
func (c *Cluster) tail(w *workerConn) {
	// Without a mirror (p2p), delivery starts at the worker's stream head; the
	// worker's node is fresh each launch, so there is nothing earlier to resume.
	var from int64
	if w.mirror != nil {
		from = w.mirror.next
	}

	var (
		trouble  time.Time // when the current run of failures began
		attempts int
		// batch is how many results one read asks for; halved when a batch of
		// legal results is together too large to carry.
		batch = resultBatch
	)

	for {
		if w.ctx.Err() != nil || w.dead.Load() {
			return
		}

		// Checked before the read: a wedged connection hangs rather than fails,
		// so a window enforced only after a read is one a hung read never reaches.
		if !trouble.IsZero() && time.Since(trouble) >= c.cfg.reconnect() {
			c.log.Error("wings: worker did not come back", "worker", w.id, "after", time.Since(trouble))
			c.journal.record(journalEntry{Kind: journalWorkerGone, Worker: w.id, Err: "unreachable"})
			w.dead.Store(true)
			c.redispatchFrom(w, true)
			return
		}

		// Every read is bounded: a broken connection can hang forever, and while
		// in trouble the bound is the remaining window so retries cannot outlast it.
		var (
			recs []dsclient.OffsetRecord[resultEnvelope]
			err  error
		)
		if trouble.IsZero() {
			readCtx, cancel := context.WithTimeout(w.ctx, pollInterval)
			recs, err = w.results.ReadBlocking(readCtx, from, batch)
			expired := readCtx.Err() != nil
			cancel()
			// Our own poll expiring on a healthy worker is just an idle interval,
			// judged by the context since gRPC's error does not wrap it.
			if err != nil && expired && w.ctx.Err() == nil {
				continue
			}
		} else {
			// A worker in trouble is asked a non-blocking question, so a recovered
			// one with nothing to deliver is still seen to be back.
			limit := min(c.cfg.reconnect()-time.Since(trouble), 5*time.Second)
			readCtx, cancel := context.WithTimeout(w.ctx, limit)
			recs, err = w.results.Read(readCtx, from, batch)
			cancel()
		}

		if err != nil {
			if w.ctx.Err() != nil {
				return
			}
			if w.dead.Load() {
				return // already retired deliberately
			}

			// A too-large message is neither a broken link nor a dead worker:
			// usually a batch of legal results, so ask for fewer.
			if status.Code(err) == codes.ResourceExhausted {
				if batch > 1 {
					batch /= 2
					continue
				}
				// A single record that cannot be carried: nothing decodes, so
				// nothing says which job it was. Skipped; it stays outstanding
				// until its own bound settles it.
				c.log.Error("wings: skipping a result too large for the connection to carry",
					"worker", w.id, "offset", from, "err", err,
					"hint", "the worker that produced it was built from different source; "+
						"output this size belongs on a flow.Channel, streamed rather than returned")
				from++
				continue
			}

			// A worker we can see has exited is dead now; no reason to wait out
			// the reconnect window. Only a local worker exits under us like this
			// (a remote's machine is watched instead), so an exit is the job's
			// worker dying — charged, which is how a job that kills every worker
			// is eventually given up on.
			if w.hasExited() {
				c.log.Error("wings: worker exited", "worker", w.id, "err", err)
				c.journal.record(journalEntry{Kind: journalWorkerGone, Worker: w.id, Err: "process exited"})
				w.dead.Store(true)
				c.redispatchFrom(w, false)
				return
			}

			if trouble.IsZero() {
				trouble, attempts = time.Now(), 0
				c.log.Warn("wings: lost contact with worker, retrying",
					"worker", w.id, "err", err, "giving_up_after", c.cfg.reconnect())
			}
			// The reconnect window is for a dropped network connection; a machine
			// the cloud confirms is gone is not coming back, so do not wait it out.
			if c.machineGone(w) {
				c.log.Error("wings: worker's machine is gone", "worker", w.id, "after", time.Since(trouble))
				c.journal.record(journalEntry{Kind: journalWorkerGone, Worker: w.id, Err: "machine is gone"})
				w.dead.Store(true)
				c.redispatchFrom(w, true)
				return
			}
			attempts++
			if !sleepCtx(w.ctx, reconnectBackoff(attempts)) {
				return
			}
			continue
		}

		if !trouble.IsZero() {
			c.log.Info("wings: worker is back", "worker", w.id, "after", time.Since(trouble))
			trouble, attempts = time.Time{}, 0
		}
		// Grown back after a read that fit, so a run of large results is not
		// paid for by a permanently timid batch.
		batch = min(batch*2, resultBatch)

		for _, r := range recs {
			// Mirrored before delivery, so a result a caller saw completed is
			// never one a recovery would see outstanding. In p2p the result stream
			// is itself durable and replicated, so there is nothing to copy.
			if w.mirror != nil {
				if err := w.mirror.append(w.ctx, r.Offset, r.Record); err != nil {
					if w.ctx.Err() != nil {
						return
					}
					// Coordinator storage failing is not the worker's fault and a
					// re-read would not fix it: report, but still deliver.
					c.log.Error("wings: could not mirror result", "worker", w.id, "err", err)
				}
			}
			from = r.Offset + 1
			if r.Record.Yield != nil || !c.pulls(w) {
				c.deliver(r.Record)
				continue
			}
			// Off this loop, which is what notices the worker dying: a job whose
			// writes never come home must stay outstanding to be moved.
			res := r.Record
			c.wg.Add(1)
			w.wg.Go(func() {
				defer c.wg.Done()
				if c.awaitPulled(w, res.ID) {
					c.deliver(res)
				}
			})
		}
	}
}

// machineProbeInterval is how often watchMachine asks a remote worker's machine
// whether it still exists.
const machineProbeInterval = 15 * time.Second

// watchMachine reaps a remote worker as soon as its provider confirms the machine
// is gone, instead of waiting for a read on the worker's result stream to fail —
// in p2p that stream is replicated, so reads keep succeeding from a surviving
// replica and the tail loop can take many minutes to notice the worker died. Only
// a definite "gone" reaps; the reap is idempotent with the tail path via w.dead.
func (c *Cluster) watchMachine(w *workerConn) {
	if _, ok := w.machine.(Prober); !ok {
		return
	}
	for {
		if !sleepCtx(w.ctx, machineProbeInterval) {
			return
		}
		if w.dead.Load() {
			return
		}
		if c.machineGone(w) && w.dead.CompareAndSwap(false, true) {
			c.log.Error("wings: worker's machine is gone", "worker", w.id)
			c.journal.record(journalEntry{Kind: journalWorkerGone, Worker: w.id, Err: "machine is gone"})
			c.redispatchFrom(w, true)
			return
		}
	}
}

// machineGone asks a worker's machine, if it can be asked, whether it has ceased
// to exist. Only a definite answer counts; an unanswered question is not gone.
func (c *Cluster) machineGone(w *workerConn) bool {
	p, ok := w.machine.(Prober)
	if !ok {
		return false
	}
	ctx, cancel := context.WithTimeout(w.ctx, 10*time.Second)
	defer cancel()
	alive, err := p.Alive(ctx)
	if err != nil {
		c.log.Debug("wings: could not ask whether a worker's machine is alive", "worker", w.id, "err", err)
		return false
	}
	return !alive
}

// reconnectBackoff grows to a ceiling, so a long outage costs a handful of
// attempts rather than thousands.
func reconnectBackoff(attempt int) time.Duration {
	d := time.Duration(attempt) * 500 * time.Millisecond
	return min(d, 5*time.Second)
}

// sleepCtx waits, and reports false if ctx ended first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// deliver hands one result to whoever is waiting for it. An unknown id (a
// restart replaying old results) is ignored. So is a result from a moved-away
// attempt, unless it is a finished answer: then it is kept and the current
// attempt stopped.
func (c *Cluster) deliver(res resultEnvelope) {
	c.mu.Lock()
	p, ok := c.pending[res.ID]
	var ranOn *workerConn
	if ok {
		ranOn = p.worker
	}
	if ok && res.Attempt != p.job.Attempt {
		if !c.adoptableLocked(p, res) {
			c.mu.Unlock()
			c.log.Debug("wings: ignoring a result from an attempt that was moved away",
				"job", res.ID, "attempt", res.Attempt, "current", p.job.Attempt)
			return
		}
		stop, stopped := p.worker, p.job.Attempt
		c.unblockLocked(p)
		c.release(stop, p)
		// The adopted attempt's slot was given back when it was moved away.
		p.worker = nil
		p.job.Attempt = res.Attempt
		ranOn = p.ran[res.Attempt]
		defer func() {
			c.log.Info("wings: keeping the result of an attempt that was moved away; it finished first",
				"job", res.ID, "attempt", res.Attempt, "stopping", stopped)
			c.stopOn(stop, res.ID, stopped, fmt.Sprintf("attempt %d finished first", res.Attempt))
		}()
	}
	if ok && res.Yield != nil {
		c.yieldLocked(p, res.Yield)
		c.mu.Unlock()
		c.journal.record(journalEntry{
			Kind: journalYielded, Job: p.job.ID, Func: p.job.Func,
			Attempt: p.job.Attempt, Err: res.Yield.describe(), Yield: res.Yield,
		}.from(p.origin))
		switch {
		case res.Yield.Ready:
			c.wake(p, "it is ready and another worker has a free slot")
		case c.yieldSettled(p, res.Yield):
			c.wake(p, "what it was waiting for had already arrived")
		}
		return
	}
	var wake *pendingJob
	if ok {
		wake = c.noteSettledLocked(p, res)
		if p.recovered && p.waiters == 0 {
			// Recovered and not yet re-forked: the result is kept, unclaimed,
			// for the fork that will, and taken off its worker.
			c.unblockLocked(p)
			c.release(p.worker, p)
			p.worker = nil
		} else {
			c.forget(p)
			c.release(p.worker, p)
		}
	}
	c.mu.Unlock()
	if wake != nil {
		c.wake(wake, "the thread it was waiting for finished")
	}
	if !ok {
		return
	}
	c.journal.record(journalEntry{
		Kind: journalCompleted, Job: res.ID, Func: p.job.Func,
		Worker: workerID(ranOn), Attempt: p.job.Attempt, Err: res.Error,
	}.from(p.origin))
	p.settle(res)
}

// adoptableLocked reports whether res, from an attempt p has moved past, can
// settle p in place of the current one: a finished answer from an attempt this
// coordinator sent, whose writes the pull has kept copying. Call with mu held.
func (c *Cluster) adoptableLocked(p *pendingJob, res resultEnvelope) bool {
	if res.Attempt > p.job.Attempt || res.Error != "" || res.Yield != nil || p.incomplete || p.finished() {
		return false
	}
	return p.ran[res.Attempt] != nil
}

// unblockLocked takes back a job's report that it is waiting: it woke, or
// it is leaving the worker that said so. Call with mu held.
func (c *Cluster) unblockLocked(p *pendingJob) {
	if !p.blocked {
		return
	}
	p.blocked = false
	if p.worker != nil {
		p.worker.blocked = max(0, p.worker.blocked-max(1, p.weight))
	}
}

// sentTo notes that the job's current attempt goes to w. Call with mu held.
func (p *pendingJob) sentTo(w *workerConn) {
	if p.ran == nil {
		p.ran = map[int]*workerConn{}
	}
	p.ran[p.job.Attempt] = w
	if w.mirror != nil {
		if p.mirrorFrom == nil {
			p.mirrorFrom = map[int]int64{}
		}
		p.mirrorFrom[p.job.Attempt] = w.mirror.end.Load()
	}
}

// forget takes a job out of the outstanding set. Call with mu held.
func (c *Cluster) forget(p *pendingJob) {
	if cur, ok := c.pending[p.job.ID]; !ok || cur != p {
		return
	}
	c.unblockLocked(p)
	delete(c.pending, p.job.ID)
	c.openJobs.remove(p.job.ID)
	c.metrics.settled(p.moves)
	if !p.started.IsZero() {
		ran := time.Since(p.started)
		if c.sched != nil {
			c.sched.finished(p.job.Func, ran)
		}
	}
	// The job has settled for good — its result is recorded in the caller, and a
	// replay never re-enters a returned call — so its history is dead, along with any
	// abandoned earlier attempts'. Drop it, mirroring how the flow layer drops an
	// in-process thread's history once it is joined (flow.Future.Await); the kept
	// attempt's recordings stay for the handles it returned, and RetainHistory keeps
	// the history too, for inspection (dropOutputsOf honours both). Not while
	// stopping: this can run on a caller's uncounted goroutine, and closed is set
	// under this lock before Stop waits, so seeing it clear means the add to the wait
	// group lands first. Only when the engine is up: with nothing brought home there
	// is nothing to reclaim, and starting it here would race a teardown.
	if !c.closed && c.sharedUp.Load() {
		job, keep := p.job.ID, p.job.Attempt
		writers := maps.Clone(p.ran)
		c.wg.Go(func() {
			c.dropOutputsOf(job, keep, writers)
		})
	}
	// The activity has returned, so the channels it created hold nothing a replay
	// needs — its result is recorded, and replay re-inserts it rather than running
	// the activity again. Retire them mid-run, so a long run of short activities
	// does not accumulate their channel data.
	if !c.closed && !c.cfg.RetainChannelData && p.origin.Run != "" && p.origin.Thread != "" {
		job, origin := p.job.ID, p.origin
		c.wg.Go(func() { c.retireJobChannels(job, origin) })
	}
	if key := p.origin.Key(); key != "" {
		if cur, ok := c.byOrigin[key]; ok && cur == p {
			delete(c.byOrigin, key)
			// A later thread of run code descending from this call replays through its
			// history; ranAs remembers which job to ask (see threadHistory). Only worth
			// keeping when the history survives the settle: without RetainHistory the
			// drop above reclaims it, so ranAs would only ever lead to threadHistory's
			// flow.NewStore fallback — recording it then just grows the map for the
			// coordinator's life. A non-terminating run therefore leaks nothing here.
			if c.cfg.RetainHistory {
				c.ranAs[key] = p.job.ID
			}
		}
	}
}

// coordOutputsFor returns the transactional producer for a coordinator thread,
// keyed by its qualified "<run>/<thread>" id and created on first use. The
// thread's history sink and the shared-channel links it writes through share it,
// so their writes commit in one transaction.
func (c *Cluster) coordOutputsFor(id string) (*coordOutputs, error) {
	client, err := c.sharedClient()
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.coordOut == nil {
		c.coordOut = map[string]*coordOutputs{}
	}
	a := c.coordOut[id]
	if a == nil {
		a = newCoordOutputs(client, id, c.cfg.commitInterval())
		c.coordOut[id] = a
	}
	return a, nil
}

// finishRun closes out a coordinator run's transactions, one per thread: a run
// that completed commits each tail, one that stopped abandons them, and either way
// the producers are dropped. Called on every exit from a run so a long-lived
// coordinator does not accumulate producers. A thread's producer is keyed under
// "<run>/<thread>", so the run's are those with the "<run>/" prefix.
func (c *Cluster) finishRun(ctx context.Context, run string, ok bool) {
	prefix := run + "/"
	c.mu.Lock()
	var outs []*coordOutputs
	for id, a := range c.coordOut {
		if strings.HasPrefix(id, prefix) {
			outs = append(outs, a)
			delete(c.coordOut, id)
		}
	}
	c.mu.Unlock()
	for _, a := range outs {
		if ok {
			if err := a.finish(ctx); err != nil {
				c.log.Warn("wings: commit a finished run's history", "run", run, "err", err)
			}
			continue
		}
		a.abandon(ctx)
	}
}

// forgetRun releases the in-memory lineage index for a run that has finished for
// good, so ranAs does not grow without bound over a coordinator's life. Its
// entries are keyed by origin (run/thread#step), and every thread of a run
// carries that run's name, so the run's entries are exactly those under "run/".
// Safe only once the whole run is done: while it runs, a later thread of run
// code still replays through an ancestor's history via ranAs (see threadHistory).
func (c *Cluster) forgetRun(run string) {
	prefix := run + "/"
	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.ranAs {
		if strings.HasPrefix(key, prefix) {
			delete(c.ranAs, key)
		}
	}
	// The run is finished for good and will not resume, so its channels' value and
	// consume streams — kept otherwise so a resume can replay receives — are now
	// dead. Retire whatever its per-activity reclaim left (retireRunChannels).
	if !c.closed && !c.cfg.RetainChannelData {
		c.wg.Go(func() { c.retireRunChannels(run) })
	}
}

// settle publishes a job's outcome to everyone waiting on it, exactly once.
func (p *pendingJob) settle(res resultEnvelope) {
	p.once.Do(func() {
		p.res = res
		close(p.done)
	})
}

// workerID names the worker a job was on, or nothing when it never reached one.
func workerID(w *workerConn) string {
	if w == nil {
		return ""
	}
	return w.id
}

// release credits job p back to worker w. Call with mu held. A nil worker is
// expected: a job briefly has none while moveJob fails it.
func (c *Cluster) release(w *workerConn, p *pendingJob) {
	if w == nil {
		return
	}
	w.inflight = max(0, w.inflight-max(1, p.weight))
	if w.inflight == 0 {
		w.idleSince = time.Now()
	}
}

// charge assigns job p to worker w, weighed by the slots it takes there. Call
// with mu held.
func (c *Cluster) charge(w *workerConn, p *pendingJob) {
	p.weight = jobWeight(p.job.Func, c.slotsOf(w), w.sizeOf())
	w.inflight += p.weight
	w.idleSince = time.Time{}
}

// redispatchFrom re-sends everything a dead worker still owed us. This is where
// at-least-once is paid for: a job may have finished on the dead worker and died
// with its result, and nothing here can tell that from one that never ran. Set
// infra when the node was lost to something other than the job (unreachable,
// machine gone, preempted), so the retries do not spend the attempt budget.
func (c *Cluster) redispatchFrom(dead *workerConn, infra bool) {
	c.mu.Lock()
	var orphans []*pendingJob
	for _, p := range c.pending {
		if p.worker == dead {
			orphans = append(orphans, p)
		}
	}
	c.mu.Unlock()

	if len(orphans) == 0 {
		return
	}
	c.log.Warn("wings: redispatching jobs from lost worker", "worker", dead.id, "jobs", len(orphans))

	for _, p := range orphans {
		// In p2p, learn which channels the lost attempt read so the retry can
		// prefer a peer still leading that data. Off the lock, best effort:
		// without it the move falls back to plain balance.
		if c.p2p != nil {
			if ids, err := c.receivedChannels(c.ctx, c.shared.Load(), p.job); err == nil && len(ids) > 0 {
				c.mu.Lock()
				p.channels = ids
				c.mu.Unlock()
			}
		}
		c.moveJob(p, fmt.Sprintf("worker %s was lost", dead.id), moveLost, infra)
	}
}

// moveJob sends one outstanding job to a different worker. The job keeps its id,
// gains an attempt, and carries its last checkpoint so a long job does not
// restart from nothing. The old worker is credited back, or it would never be
// reaped and its machine would bill on until the cluster stopped. Set infra when
// the move is forced by losing the node, not by the job, so it does not spend the
// attempt budget.
func (c *Cluster) moveJob(p *pendingJob, why, reason string, infra bool) {
	c.move(p, why, reason, true, infra)
}

// move is moveJob, with a say in whether the move counts against the job's
// attempt budget. A move on suspicion is counted (so a job that kills every
// worker is eventually given up on); a move for balance, of a job that has not
// started, is not. An infra move is counted but also lifts the ceiling, so
// losing the node under a job never gives up on it.
func (c *Cluster) move(p *pendingJob, why, reason string, counted, infra bool) {
	c.mu.Lock()
	if cur, still := c.pending[p.job.ID]; !still || cur != p {
		c.mu.Unlock()
		return
	}
	c.unblockLocked(p)
	from, left := p.worker, p.job.Attempt
	if reason != "" {
		p.moveReason = reason
	}
	if from != nil {
		p.left = from
	}
	// Raised before any give-up check and once per lost node, matching the attempt
	// this move will add, so an infrastructure loss is net-neutral on the budget.
	if infra && p.placed {
		p.infraMoves++
	}
	if p.incomplete {
		// Recovered from the journal, which has no input: nothing to send until
		// the replay forks it again. Held until then.
		if from != nil {
			c.release(from, p)
		}
		p.worker = nil
		p.since, p.started, p.beat = time.Time{}, time.Time{}, time.Time{}
		job := p.job
		c.openJobs.put(p.recordLocked())
		c.mu.Unlock()
		c.log.Warn("wings: a recovered job has nothing to run it on; holding it until it is forked again",
			"job", job.ID, "fn", job.Func, "why", why)
		c.journal.record(journalEntry{
			Kind: journalHeld, Job: job.ID, Func: job.Func, Attempt: left, Err: why,
		}.from(p.origin))
		c.stopOn(from, job.ID, left, why)
		return
	}
	if counted && p.placed && p.job.Attempt+1 >= c.cfg.attempts()+p.infraMoves {
		if from != nil {
			c.release(from, p)
			p.worker = nil
		}
		c.mu.Unlock()
		c.stopOn(from, p.job.ID, left, why)
		c.failPending(p, fmt.Errorf("wings: %s gave up after %d attempts; last: %s",
			p.job.Func, c.cfg.attempts(), why))
		return
	}
	w := c.pickPreferring(from, c.preferredWorkerLocked(p))
	if reason == moveSendFailed && w == from {
		// The worker it could not be handed to is the only choice: sending again at
		// once loops faster than its loss is noticed, so the job waits a moment.
		w = nil
		c.placeHeldSoon()
	}
	if w == nil {
		// Nowhere to send it now. The fleet is kept at size, so a replacement is
		// coming; the job waits with no worker and its clocks stopped until adopt
		// places it, rather than failing on the spot.
		if from != nil {
			c.release(from, p)
		}
		p.worker = nil
		p.since, p.started, p.beat = time.Time{}, time.Time{}, time.Time{}
		// Copied under the lock: adopt may place this job (rewriting p.job)
		// before the lines below run.
		job := p.job
		c.openJobs.put(p.recordLocked())
		c.mu.Unlock()
		c.log.Warn("wings: no live worker for a job; holding it until one arrives",
			"job", job.ID, "fn", job.Func, "why", why)
		c.journal.record(journalEntry{
			Kind: journalHeld, Job: job.ID, Func: job.Func, Attempt: left, Err: why,
		}.from(p.origin))
		c.stopOn(from, job.ID, left, why)
		return
	}
	if from != nil {
		c.release(from, p)
	}
	if p.left != nil && p.left != w {
		p.moves++
		c.metrics.moved(p.moveReason, p.stateBytes)
	}
	p.left = nil
	job := p.job
	// A held job placed for the first time is not on its second attempt: nothing ran.
	if p.placed {
		job.Attempt++
	}
	p.placed = true
	job.Checkpoint = p.checkpoint
	p.job = job
	p.worker = w
	p.sentTo(w)
	p.since = time.Now()
	p.started = time.Time{}
	p.beat = time.Time{}
	c.charge(w, p)
	recorded := c.openJobs.put(p.recordLocked())
	c.mu.Unlock()

	c.journal.record(journalEntry{
		Kind: journalRedispatch, Job: job.ID, Func: job.Func,
		Worker: w.id, Attempt: job.Attempt, Err: why,
	}.from(p.origin))

	// Off the watchdog's goroutine (copying a large recording must not stall a
	// sweep), but on the wait group so it does not outlive Stop and run against a
	// closed engine.
	c.wg.Go(func() {
		// Stop the abandoned attempt so its slot is not lost, but only after its
		// outputs are level below: stopping first would cut that copy short.
		defer c.stopOn(from, job.ID, left, why)
		// What abandoned attempts recorded reaches the retry only through here;
		// their handles never left in a result. Wait for the old worker's writes
		// to reach the coordinator first, or the retry resumes from less than survived.
		c.drainOutputs(c.ctx, from, job.ID)

		priors, err := c.priorsOf(c.ctx, w, job.ID)
		if err != nil {
			c.log.Warn("wings: could not look for what a job recorded",
				"job", job.ID, "err", err)
		}
		job.Priors = priors
		if err := c.hydrate(c.ctx, w, job.Priors); err != nil {
			// Not fatal: a retry that cannot read its predecessor's recordings
			// starts over, which is slow but correct.
			c.log.Warn("wings: could not give a retry its predecessor's recordings",
				"job", job.ID, "worker", w.id, "err", err)
			job.Priors = nil
		}
		if err := c.hydrateHistory(c.ctx, w, job); err != nil {
			// Same trade: a retry without its history starts from the top.
			c.log.Warn("wings: could not give a retry its predecessor's history",
				"job", job.ID, "worker", w.id, "err", err)
		}
		if err := c.hydrateChannels(c.ctx, w, job); err != nil {
			// Not fatal: the replay still reads the canonical once the push is
			// discovered, only later — this just gets it there sooner.
			c.log.Warn("wings: could not pre-push a moved job's channels",
				"job", job.ID, "worker", w.id, "err", err)
		}
		if err := c.hydrateLineage(c.ctx, w, job); err != nil {
			// Not the same trade: a thread of run code without its ancestors
			// cannot run at all, so the attempt fails and the next is tried elsewhere.
			c.log.Warn("wings: could not give a thread of run code its ancestors' histories",
				"job", job.ID, "worker", w.id, "err", err)
		}
		<-recorded
		if err := c.send(c.ctx, w, job); err != nil {
			c.log.Warn("wings: could not hand a moved job to a worker; moving it again",
				"job", job.ID, "worker", w.id, "err", err)
			c.move(p, fmt.Sprintf("could not hand it to %s: %v", w.id, err), moveSendFailed, true, unavailable(err))
		}
	})
}

// onBeat records that a job is still alive, and where it has got to. A beat for
// an unknown id, or from a superseded attempt, is ignored: crediting the latter
// would reset the retry's clock and could roll its checkpoint back.
func (c *Cluster) onBeat(b beatEnvelope) {
	if b.Lost != "" {
		c.onLost(b)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := c.pending[b.Job]
	if !ok || b.Attempt != p.job.Attempt {
		return
	}
	now := time.Now()
	// Any beat marks the job started: the first report can go missing, and a
	// visibly progressing job must not stay exempt from its bounds.
	if p.started.IsZero() {
		p.started = now
		if !p.since.IsZero() {
			c.metrics.started(p.moveReason, now.Sub(p.since))
			if c.sched != nil {
				c.sched.started(now.Sub(p.since))
			}
		}
	}
	// The attempt is running, so its history is being written: follow it for
	// the calls it makes. Once per attempt, from whichever beat comes first.
	c.followHistory(p, b.Attempt)
	if b.Started {
		// The one report that is not progress. Leaving beat alone keeps the
		// heartbeat clock honest: it runs from started until the job actually
		// says something.
		return
	}
	p.beat = now
	if b.Wait != "" && !p.blocked {
		p.blocked, p.wait = true, b.Wait
		if p.worker != nil {
			p.worker.blocked += max(1, p.weight)
		}
	}
	if b.Evicted {
		// The worker dropped the waiter's footprint but still owns it and will
		// reload it in place; the job stays blocked here. Recorded for the picture,
		// a hook for the coordinator to relocate or preempt it later.
		p.evicted = true
		if !p.blocked {
			p.blocked = true
			if p.worker != nil {
				p.worker.blocked += max(1, p.weight)
			}
		}
	}
	if b.Woke {
		p.evicted = false
		c.unblockLocked(p)
	}
	if len(b.Checkpoint) > 0 {
		p.checkpoint, p.checkpointAt = b.Checkpoint, now
	}
	if b.Report != nil {
		p.report = b.Report
		p.pace.note(b.Attempt, b.Report.Done, now)
	}
}

// onLost moves a job whose current attempt can no longer commit, rather than
// waiting out its heartbeat bound.
func (c *Cluster) onLost(b beatEnvelope) {
	c.mu.Lock()
	p, ok := c.pending[b.Job]
	if !ok || b.Attempt != p.job.Attempt {
		c.mu.Unlock()
		return
	}
	fn, on := p.job.Func, workerID(p.worker)
	c.mu.Unlock()
	c.log.Warn("wings: moving a job that can no longer commit", "job", b.Job, "fn", fn, "worker", on, "err", b.Lost)
	c.move(p, "it could no longer commit what it wrote: "+b.Lost, moveLostCommit, true, false)
}

// watchdog moves jobs that have gone quiet and fails ones that have run too
// long.
//
// One goroutine for the whole cluster rather than a timer per job: the
// interesting quantity is a deadline that has already passed, and scanning a
// map of outstanding jobs once a second costs nothing next to the work they
// represent.
func (c *Cluster) watchdog() {
	t := time.NewTicker(watchdogInterval)
	defer t.Stop()
	var forgot time.Time
	for {
		select {
		case <-c.policyCtx.Done():
			return
		case now := <-t.C:
			c.sweep(now)
			c.rebalance(now)
			c.shedOverfull(now)
			c.moveFromOverloaded(now)
			c.pack(now)
			c.reapDead()
			if now.Sub(forgot) >= forgetGoneEvery {
				forgot = now
				c.forgetGoneP2PNodes()
			}
		}
	}
}

func (c *Cluster) sweep(now time.Time) {
	var (
		stuck []*pendingJob
		whys  []string
		slow  []*pendingJob
		due   []*pendingJob
	)

	c.mu.Lock()
	for _, p := range c.pending {
		if p.finished() {
			continue // settled, kept for a fork that has not come yet
		}
		if p.yield != nil {
			if p.yield.Ready || !p.yield.Until.IsZero() && !now.Before(p.yield.Until) {
				due = append(due, p)
			}
			continue
		}
		isStuck, isSlow := p.overdue(now)
		switch {
		case isSlow:
			// Before isStuck: a job over its total bound is failed, not moved to
			// spend the same time again elsewhere.
			slow = append(slow, p)
		case isStuck:
			// The reason is named under the lock, since which bound it hit
			// depends on state the lock guards.
			why := fmt.Sprintf("no heartbeat for %s", p.bounds.Heartbeat)
			if p.started.IsZero() {
				why = fmt.Sprintf("not started within %s", p.bounds.Start)
			}
			stuck = append(stuck, p)
			whys = append(whys, why)
		}
	}
	c.mu.Unlock()

	for _, p := range slow {
		c.log.Warn("wings: job exceeded its timeout", "job", p.job.ID, "fn", p.job.Func,
			"timeout", p.bounds.Timeout)
		c.failPending(p, fmt.Errorf("wings: %s exceeded its %s timeout", p.job.Func, p.bounds.Timeout))
	}
	for i, p := range stuck {
		c.log.Warn("wings: job is overdue, moving it", "job", p.job.ID,
			"fn", p.job.Func, "worker", workerID(p.worker), "why", whys[i])
		c.moveJob(p, whys[i], moveOverdue, false)
	}
	for _, p := range due {
		c.wake(p, "its sleep is over")
	}
}

func (c *Cluster) failPending(p *pendingJob, err error) {
	c.mu.Lock()
	cur, ok := c.pending[p.job.ID]
	var wake *pendingJob
	if ok && cur == p {
		wake = c.noteSettledLocked(p, resultEnvelope{ID: p.job.ID, Error: err.Error()})
		c.forget(p)
	}
	w, attempt := p.worker, p.job.Attempt
	c.mu.Unlock()
	if !ok || cur != p {
		return
	}
	if wake != nil {
		c.wake(wake, "the thread it was waiting for failed")
	}
	// A job failed for taking too long is usually still running it; tell the
	// worker to stop. Off the watchdog's goroutine, on the wait group.
	c.wg.Go(func() {
		c.stopOn(w, p.job.ID, attempt, err.Error())
	})
	c.journal.record(journalEntry{
		Kind: journalFailed, Job: p.job.ID, Func: p.job.Func,
		Worker: workerID(p.worker), Attempt: p.job.Attempt, Err: err.Error(),
	}.from(p.origin))
	p.settle(resultEnvelope{ID: p.job.ID, Error: err.Error()})
}

// stopOn tells a worker to stop an attempt nobody wants the answer to. Best
// effort: a worker that cannot hear runs the attempt out and its result is
// dropped. When it works it reclaims the slot the attempt was holding.
func (c *Cluster) stopOn(w *workerConn, job string, attempt int, why string) {
	if w == nil || w.control == nil || w.dead.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(w.ctx), 10*time.Second)
	defer cancel()
	if _, err := w.control.Append(ctx, []controlEnvelope{{Job: job, Attempt: attempt, Why: why}}); err != nil {
		c.log.Debug("wings: could not tell a worker to stop a job", "worker", w.id, "job", job, "err", err)
	}
}

// pick chooses where a job goes: it packs, onto the fullest worker with a slot
// free, so the others stay idle long enough to be retired. With no slot free
// anywhere it queues on the least loaded. Call with mu held.
func (c *Cluster) pick() *workerConn { return c.pickBut(nil) }

// pickBut is pick, preferring anywhere but one worker — a job is usually moved
// because of where it was — and but a worker being emptied. Either is still used
// when it is the only one.
func (c *Cluster) pickBut(avoid *workerConn) *workerConn {
	var best, fallback *workerConn
	for _, w := range c.workers {
		if !w.available() {
			continue
		}
		if w == avoid || w.vacating {
			if fallback == nil || c.placesBefore(w, fallback) {
				fallback = w
			}
			continue
		}
		if best == nil || c.placesBefore(w, best) {
			best = w
		}
	}
	if best != nil {
		return best
	}
	return fallback
}

// placesBefore orders workers for pick: one with a slot free before one
// without; among those with one, with FillCPU one with CPU to spare first, then
// the cheaper per slot, then the fuller; among those without, the less loaded.
// Call with mu held.
func (c *Cluster) placesBefore(a, b *workerConn) bool {
	ra, rb := c.hasRoom(a), c.hasRoom(b)
	switch {
	case ra != rb:
		return ra
	case ra:
		if fa, fb := a.cpuFull(), b.cpuFull(); c.cfg.FillCPU && fa != fb {
			return fb
		}
		if pa, pb := c.slotPrice(a), c.slotPrice(b); pa != pb && pa > 0 && pb > 0 {
			return pa < pb
		}
		if a.load() != b.load() {
			return a.load() > b.load()
		}
		return a.inflight > b.inflight
	default:
		if a.load() != b.load() {
			return a.load() < b.load()
		}
		return a.inflight < b.inflight
	}
}

// cpuFull reports whether w's last report had its CPUs full. Call with the
// cluster's mu held.
func (w *workerConn) cpuFull() bool {
	return w.stats != nil && w.stats.CPUs > 0 && w.stats.CPU >= fillFull*float64(w.stats.CPUs)
}

// price is what w's machine costs per hour, zero when not known.
func (w *workerConn) price() float64 {
	if p, ok := w.machine.(Priced); ok {
		return p.HourlyPrice()
	}
	return 0
}

// slotPrice is what one of w's slots costs per hour, zero when not known. Call
// with mu held.
func (c *Cluster) slotPrice(w *workerConn) float64 {
	if n := c.slotsOf(w); n > 0 {
		return w.price() / float64(n)
	}
	return 0
}

// slotsOf is how many jobs w runs at once, or 0 until it has said. Call with mu
// held.
func (c *Cluster) slotsOf(w *workerConn) int {
	if c.cfg.Concurrency > 0 {
		return c.cfg.Concurrency
	}
	if w.stats != nil {
		return w.stats.Slots
	}
	return 0
}

// hasRoom reports whether w has a slot free; a worker that has not said how
// many it has is taken to have one. Call with mu held.
func (c *Cluster) hasRoom(w *workerConn) bool {
	return w.load() < max(1, c.slotsOf(w))
}

// pickPreferring is pickBut with a locality preference: if prefer is available,
// not the worker being moved away from, and has a slot free (or no worker has
// one and it is no more loaded than the pick), it wins — so a job goes to a peer
// that holds its data when doing so costs no slot. Call with mu held.
func (c *Cluster) pickPreferring(avoid, prefer *workerConn) *workerConn {
	best := c.pickBut(avoid)
	if prefer == nil || prefer == avoid || !prefer.available() {
		return best
	}
	if best == nil || c.hasRoom(prefer) || (!c.hasRoom(best) && prefer.load() <= best.load()) {
		return prefer
	}
	return best
}

// leaderWorker is the worker whose p2p node leads a stream, or nil when this is
// not p2p, the stream is unplaced or leaderless, or its leader is the
// coordinator (which runs no work). Call with mu held: it reads c.workers.
func (c *Cluster) leaderWorker(stream string) *workerConn {
	if c.p2p == nil {
		return nil
	}
	id, ok := c.p2p.leaderOf(stream)
	if !ok {
		return nil
	}
	for _, w := range c.workers {
		if w.id == id {
			return w
		}
	}
	return nil
}

// preferredWorkerLocked is where a job's data lives: the worker leading the
// first channel its last run received from, so a redispatch reads that channel
// node-locally. Nil when the job shares no channel or its leader is gone. Call
// with mu held.
func (c *Cluster) preferredWorkerLocked(p *pendingJob) *workerConn {
	for _, id := range p.channels {
		if w := c.leaderWorker(chanValues(id)); w != nil {
			return w
		}
	}
	return nil
}

// submit places one job and returns a handle to its outcome.
func (c *Cluster) submit(ctx context.Context, fnName string, payload []byte) (*pendingJob, error) {
	return c.submitJob(ctx, jobEnvelope{Func: fnName, Payload: payload})
}

// submitJob is submit for a job already described: a function on its input, or a
// thread of run code by its lineage. Everything but what the job does is filled in here.
func (c *Cluster) submitJob(ctx context.Context, job jobEnvelope) (*pendingJob, error) {
	job.ID = c.epoch + "-" + strconv.FormatUint(c.nextID.Add(1), 36)
	// The fleet's capacity travels with the job, so a thread that fans out reads
	// the cluster's parallelism, not one worker's.
	job.Capacity = c.maxParallelism()
	p := &pendingJob{
		job:    job,
		done:   make(chan struct{}),
		bounds: boundsOf(job.Func),
		origin: flow.OriginFrom(ctx),
	}
	job.Run, job.Thread = p.origin.Run, p.origin.Thread

	key := p.origin.Key()

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errors.New("wings: cluster is stopped")
	}
	job.Nested = c.parentJobLocked(p.origin) != nil
	p.job = job
	// A replayed call whose predecessor had not finished rejoins that job rather
	// than dispatching a second copy of the same work.
	if key != "" {
		if live, ok := c.byOrigin[key]; ok {
			live.waiters++
			// A recovered job has been held waiting for exactly this fork, which
			// carries its input.
			place := live.complete(job)
			c.mu.Unlock()
			c.journal.record(journalEntry{
				Kind: journalAttached, Job: live.job.ID, Func: live.job.Func,
				Worker: workerID(live.worker), Attempt: live.job.Attempt,
			}.from(live.origin))
			if place {
				c.moveJob(live, "recovered with nothing to run it on, and now forked again", "", false)
			}
			return live, nil
		}
	}
	w := c.pick()
	if w == nil {
		// No worker right now. The fleet is kept at size, so one is coming; the
		// job is held until adopt places it, bounded by the caller's context,
		// rather than failed outright.
		p.waiters = 1
		p.ran = map[int]*workerConn{}
		c.pending[job.ID] = p
		if key != "" {
			c.byOrigin[key] = p
		}
		c.openJobs.put(p.recordLocked())
		c.mu.Unlock()
		c.log.Warn("wings: no live worker for a new job; holding it until one arrives",
			"job", job.ID, "fn", job.Func)
		c.journal.record(journalEntry{
			Kind: journalHeld, Job: job.ID, Func: job.Func, Err: "no live worker",
		}.from(p.origin))
		return p, nil
	}
	p.worker = w
	p.placed = true
	p.sentTo(w)
	p.since = time.Now()
	p.waiters = 1
	c.pending[job.ID] = p
	if key != "" {
		c.byOrigin[key] = p
	}
	c.charge(w, p)
	recorded := c.openJobs.put(p.recordLocked())
	c.mu.Unlock()

	// A thread of run code is reached through its ancestors, whose histories the
	// worker must have before the job: see lineage.go. Recorded before it is sent,
	// so no worker runs a job a coordinator taking over would not know of.
	err := c.hydrateLineage(ctx, w, job)
	if err == nil {
		<-recorded
		err = c.send(ctx, w, job)
	}
	if err != nil {
		// The worker is failing, not the job: it was picked a moment ago and no
		// longer answers. Move the job rather than fail it, but counted, so a job
		// nothing can ever be handed to fails rather than loops.
		c.log.Warn("wings: could not hand a job to a worker; moving it",
			"job", job.ID, "worker", w.id, "err", err)
		c.move(p, fmt.Sprintf("could not hand it to %s: %v", w.id, err), moveSendFailed, true, unavailable(err))
		return p, nil
	}
	c.journal.record(journalEntry{
		Kind: journalSubmitted, Job: job.ID, Func: job.Func, Worker: w.id,
	}.from(p.origin))
	return p, nil
}

// await blocks for one job's outcome.
func (c *Cluster) await(ctx context.Context, p *pendingJob) (resultEnvelope, error) {
	select {
	case <-p.done:
		c.mu.Lock()
		p.waiters--
		if p.recovered && p.waiters <= 0 {
			// Kept unclaimed until now. See deliver.
			c.forget(p)
		}
		c.mu.Unlock()
		return p.res, nil

	case <-ctx.Done():
		// Abandoned only by the last caller still interested: a retried workflow
		// can have one attempt give up while the next has already rejoined.
		c.mu.Lock()
		p.waiters--
		if p.waiters <= 0 {
			if cur, ok := c.pending[p.job.ID]; ok && cur == p {
				c.forget(p)
				c.release(p.worker, p)
				// Just credited back a job the worker may still be running; tell
				// it to stop. Off this goroutine, and not once Stop is waiting.
				if w := p.worker; w != nil && !c.closed {
					job, attempt := p.job.ID, p.job.Attempt
					c.wg.Go(func() {
						c.stopOn(w, job, attempt, "its caller gave up")
					})
				}
			}
		}
		c.mu.Unlock()
		return resultEnvelope{}, ctx.Err()

	case <-c.ctx.Done():
		c.mu.Lock()
		p.waiters--
		c.mu.Unlock()
		// A context error, not the job's answer: to the waiting run this is an
		// interruption, to be resumed by the next coordinator.
		return resultEnvelope{}, fmt.Errorf("wings: cluster stopped while waiting for a result: %w", context.Canceled)
	}
}

// Workers reports how many workers are currently in service.
func (c *Cluster) Workers() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, w := range c.workers {
		if w.available() {
			n++
		}
	}
	return n
}

// Outstanding reports how many jobs have been submitted and not yet answered.
// This is the quantity autoscaling reacts to.
func (c *Cluster) Outstanding() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending)
}

// Stop shuts the workers down and releases everything the cluster provisioned,
// destroying any machines it created. Call it in a defer: an un-stopped cluster
// keeps billing.
func (c *Cluster) Stop(ctx context.Context) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.mu.Unlock()

	c.journal.record(journalEntry{Kind: journalClusterStop})

	// Waits out a scale-up under way, so the workers it brought up are in
	// c.workers below.
	c.stopPolicy()
	c.policies.Wait()

	c.mu.Lock()
	workers := slices.Clone(c.workers)
	c.mu.Unlock()

	// Drain each worker's outputs before the mirror is cancelled and its machine
	// destroyed, or a persistent Dir would keep only the front of a file whose
	// handle promised the whole of it. The workers must still be in c.workers
	// here, since that is the fleet the mirror answers for. All at once, or a
	// fleet's worth of bounded drains in a row would make Stop slow.
	var drains sync.WaitGroup
	for _, w := range workers {
		drains.Go(func() {
			c.drainOutputs(ctx, w, "")
		})
	}
	drains.Wait()

	c.mu.Lock()
	c.workers = nil
	c.mu.Unlock()

	// While the workers still hold its replicas in p2p.
	// The workers go below, after the stores close.
	for _, w := range workers {
		c.workerStates.remove(w.id)
	}
	c.openJobs.flush()
	c.openRuns.flush()
	c.settings.flush()
	c.workerStates.flush()
	c.closedChans.flush()
	c.foldCursors.flush()
	c.cancel()
	c.wg.Wait()

	// Nothing journals once the cluster's goroutines are done. Drained before the
	// workers go: in p2p they hold the journal's replicas, so a write after them
	// can never commit and would wait out its timeout only to be dropped.
	c.journal.close()
	c.openJobs.close()
	c.openRuns.close()
	c.settings.close()
	c.workerStates.close()
	c.closedChans.close()
	c.foldCursors.close()

	// From here the workers go on purpose. In p2p they are the coordinator's
	// peers, so every replication and raft failure that follows is expected, and
	// wings.machines loses the replicas a release would be recorded on; the next
	// Start closes those leases itself when it finds their machines gone.
	c.tearingDown.Store(true)
	record := c.cfg.P2P == nil

	errs := []error{c.releaseFleet(ctx, workers, record)}
	// After the workers that dialed it are gone, stop serving the engine, then
	// release it last — the in-process workers read through it.
	if c.engineSrv != nil {
		c.engineSrv.GracefulStop()
	}
	errs = append(errs, c.closeShared())
	// Close the UI last, so pprof stays reachable through teardown and a Stop-phase
	// hang is still dumpable. Close, not Shutdown: the process is exiting and a
	// graceful wait could itself block on a stuck handler.
	if c.uiSrv != nil {
		_ = c.uiSrv.Close()
	}
	c.kept.close()
	return errors.Join(errs...)
}

func (w *workerConn) close(ctx context.Context) error {
	// Every goroutine of this worker's must be gone before anything it reads
	// through is released.
	if w.stop != nil {
		w.stop()
	}
	w.wg.Wait()

	var errs []error
	if w.ownsClient && w.client != nil {
		errs = append(errs, w.client.Close())
	}
	if w.p2p != nil {
		w.p2p.close()
	}
	if w.proc != nil {
		// Kill's error is dropped: the process may already be gone, and on Windows
		// killing an exited-but-unreaped process fails, which would make every
		// shutdown after a worker loss a Stop error.
		_ = w.proc.Kill()
		// The watcher goroutine owns Wait; wait for it, since two concurrent Waits
		// on one process is undefined.
		if w.exited != nil {
			select {
			case <-w.exited:
			case <-time.After(10 * time.Second):
			}
		}
	}
	if w.machine != nil {
		err := w.machine.Close(ctx)
		w.machineGone = err == nil
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// tailBeats follows one worker's progress reports. Beats are read from the end
// of the stream (only the latest checkpoint is wanted), from the offset adopt
// captured before the worker could be given any job — captured here instead, the
// first beats of a job dispatched in between would fall behind the start and be missed.
func (c *Cluster) tailBeats(w *workerConn) {
	from := w.beatsFrom

	for {
		if w.ctx.Err() != nil || w.dead.Load() {
			return
		}
		readCtx, cancel := context.WithTimeout(w.ctx, pollInterval)
		recs, err := w.beats.ReadBlocking(readCtx, from, 256)
		expired := readCtx.Err() != nil
		cancel()
		if err != nil {
			if w.ctx.Err() != nil {
				return
			}
			// Nothing here declares a worker dead: that is the result tail's job,
			// and two goroutines racing to the same verdict only muddy it.
			if !expired {
				select {
				case <-w.ctx.Done():
					return
				case <-time.After(time.Second):
				}
			}
			continue
		}
		for _, r := range recs {
			from = r.Offset + 1
			if r.Record.Leaving {
				// The worker itself saying its machine is being taken back — not a
				// guess. Same path as a death: what it owed is moved, the machine released.
				c.log.Warn("wings: worker is leaving; its machine is being taken back", "worker", w.id)
				c.journal.record(journalEntry{Kind: journalWorkerGone, Worker: w.id, Err: "preempted"})
				w.dead.Store(true)
				c.redispatchFrom(w, true)
				return
			}
			if r.Record.Stats != nil {
				c.onWorkerStats(w, *r.Record.Stats)
				continue
			}
			if r.Record.Metrics != nil {
				c.onWorkerMetrics(w, r.Record.Metrics)
				continue
			}
			c.onBeat(r.Record)
		}
	}
}
