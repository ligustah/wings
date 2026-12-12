package wings

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ligustah/durable_streams/broker/embed"
	"github.com/ligustah/durable_streams/broker/protos"
	"github.com/ligustah/durable_streams/dsclient"
	"github.com/ligustah/durable_streams/dswire"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"

	"github.com/ligustah/wings/flow"
)

// workerNode drains one worker's job streams. It owns no broker: given a
// *dsclient.Client and a name it declares and consumes its streams, so the same
// type serves an in-process goroutine and a worker process with its own broker.
type workerNode struct {
	id      string
	timeout time.Duration
	// p2p is set when this worker runs its own node of the replicated cluster.
	// A channel-blocked thread then stays loaded and is woken by the worker's own
	// stream subscription, so it is not unloaded onto the coordinator (yield.go).
	p2p bool
	// commitInterval coalesces each attempt's transactional commits; zero commits
	// every event. Read from WINGS_COMMIT_INTERVAL, or set directly in process.
	commitInterval time.Duration
	// txBudget is how long an attempt's transaction may stay open; see sharedTxBudget.
	txBudget time.Duration
	// preemptAfter is how long a thread may hold a slot under contention before it
	// is preempted and reloaded in place; zero disables preemption. From
	// Config.PreemptAfter (WINGS_PREEMPT_AFTER). See yield.go and slots.go.
	preemptAfter time.Duration
	log          *slog.Logger

	// slots bounds how many threads run here at once. See slots.go.
	slots *slots
	// reports is what each attempt here last told the coordinator (report.go).
	reports attemptReports

	client  *dsclient.Client
	jobs    *dsclient.Stream[jobEnvelope]
	out     *dsclient.Stream[resultEnvelope]
	beats   *dsclient.Stream[beatEnvelope]
	control *dsclient.Stream[controlEnvelope]
	nested  *dsclient.Stream[jobEnvelope]

	// answers holds outcomes of calls made by attempts running here, by attempt
	// then call position (see nested.go). Guarded by runMu with running.
	answers map[string]map[string]*answerBox

	runMu sync.Mutex
	// running is how to stop each attempt here, from its wait for a first slot
	// on, keyed by job and attempt so a cancellation cannot stop the attempt
	// that replaced a moved one here.
	running map[string]context.CancelCauseFunc
	// loaded is how to end an attempt's current run alone, for the preemption,
	// eviction or unload that the worker follows with a reload.
	loaded map[string]context.CancelCauseFunc
	// leaving is set once the machine is being taken back; nothing new runs after it.
	leaving atomic.Bool
	// stopped names attempts the coordinator stopped before they reached this
	// worker, so one moved off this queue is refused rather than run.
	stopped map[string]string
	// slotWaiters are the attempts whose woken thread waits here for a slot.
	// Guarded by runMu.
	slotWaiters map[*jobSlot]struct{}

	// cpus is how many CPUs the process may use, whatever GOMAXPROCS is set to
	// to fill them. spare says the worker would keep them full with a slot
	// fewer, and giveUpSlots takes how many to give up (fill.go).
	cpus  int
	spare atomic.Bool
	// maxSlots is how many slots the worker may yet grow to.
	maxSlots    atomic.Int64
	giveUpSlots chan int

	// open names streams already stood up for a job, so opening the same name
	// twice is refused. Names carry the attempt, so a retry back on this worker
	// does not collide with its predecessor.
	openMu sync.Mutex
	open   map[string]bool
}

// newWorkerNode declares a worker's streams on client and returns its loop.
func newWorkerNode(ctx context.Context, client *dsclient.Client, id string, concurrency int, timeout, commitInterval time.Duration, log *slog.Logger) (*workerNode, error) {
	if log == nil {
		log = slog.Default()
	}
	if concurrency <= 0 {
		concurrency = runtime.NumCPU()
	}
	n := &workerNode{
		id:             id,
		cpus:           runtime.GOMAXPROCS(0),
		giveUpSlots:    make(chan int, 1),
		timeout:        timeout,
		commitInterval: commitInterval,
		txBudget:       sharedTxBudget,
		log:            log.With("worker", id),
		client:         client,
		slots:          newSlots(concurrency),
	}
	if err := n.declareStreams(ctx); err != nil {
		return nil, err
	}
	return n, nil
}

// declareStreams creates this worker's streams if they are not already there.
func (n *workerNode) declareStreams(ctx context.Context) error {
	for _, name := range []string{jobStreamFor(n.id), resultStreamFor(n.id), beatStreamFor(n.id), controlStreamFor(n.id), nestedStreamFor(n.id)} {
		ok, err := flow.StreamExists(ctx, n.client, name)
		if err != nil {
			return fmt.Errorf("wings: check stream %s: %w", name, err)
		}
		if ok {
			continue
		}
		if err := createStream(ctx, n.client, name); err != nil {
			return fmt.Errorf("wings: create stream %s: %w", name, err)
		}
	}
	var err error
	if n.jobs, err = n.client.OpenStream[jobEnvelope](jobStreamFor(n.id)); err != nil {
		return fmt.Errorf("wings: open %s: %w", jobStreamFor(n.id), err)
	}
	if n.out, err = n.client.OpenStream[resultEnvelope](resultStreamFor(n.id)); err != nil {
		return fmt.Errorf("wings: open %s: %w", resultStreamFor(n.id), err)
	}
	if n.beats, err = n.client.OpenStream[beatEnvelope](beatStreamFor(n.id)); err != nil {
		return fmt.Errorf("wings: open %s: %w", beatStreamFor(n.id), err)
	}
	if n.control, err = n.client.OpenStream[controlEnvelope](controlStreamFor(n.id)); err != nil {
		return fmt.Errorf("wings: open %s: %w", controlStreamFor(n.id), err)
	}
	if n.nested, err = n.client.OpenStream[jobEnvelope](nestedStreamFor(n.id)); err != nil {
		return fmt.Errorf("wings: open %s: %w", nestedStreamFor(n.id), err)
	}
	return nil
}

// declareOutput stands a stream up on this worker for one attempt to write. The
// coordinator's mirror finds it by name; one stream per output, so a large one
// cannot hold up another's records.
func (n *workerNode) declareOutput(ctx context.Context, stream, name string) (*dsclient.Client, error) {
	n.openMu.Lock()
	if n.open == nil {
		n.open = map[string]bool{}
	}
	if n.open[stream] {
		n.openMu.Unlock()
		return nil, fmt.Errorf("wings: this attempt already opened %q", name)
	}
	n.open[stream] = true
	n.openMu.Unlock()

	// Not ctx: a deadline here would leave a half-made stream for the next attempt.
	if err := ensureStream(context.WithoutCancel(ctx), n.client, stream); err != nil {
		return nil, err
	}
	return n.client, nil
}

// progressOf is one attempt's [flow.Progress]: heartbeats and finished steps go
// on this worker's beat stream tagged with the job and attempt.
type progressOf struct {
	n       *workerNode
	job     string
	attempt int
	txns    *attemptTxns
	slot    *jobSlot
	reports *reportPump
}

// Report implements [flow.Reporter].
func (p progressOf) Report(_ context.Context, r flow.Report) { p.reports.set(r) }

// Heartbeat commits the calling thread's own transaction before reporting
// progress, so that thread's checkpoint never claims more than a retry can be
// handed. Only the thread that beats writes into its producer, so committing it
// here is on that single writer — no cross-thread commit.
func (p progressOf) Heartbeat(ctx context.Context, checkpoint []byte) error {
	if err := p.txns.For(threadOrMain(ctx)).commit(ctx); err != nil {
		return err
	}
	if err := p.n.sendBeat(ctx, beatEnvelope{Job: p.job, Attempt: p.attempt, Checkpoint: checkpoint}); err != nil {
		return err
	}
	// Kept so a reload in place resumes from here rather than restarting (yield.go).
	if p.slot != nil {
		p.slot.setCheckpoint(checkpoint)
	}
	// A checkpoint is where a running thread cooperatively yields to a preemption:
	// its progress is now committed, so returning the cancellation unwinds it here
	// and the worker reloads it from exactly this point (yield.go).
	if _, ok := errors.AsType[*preemptError](context.Cause(ctx)); ok {
		return ctx.Err()
	}
	return nil
}

// beatRetries bounds how often an undecided beat is sent again.
const beatRetries = 5

// sendBeat publishes one progress report, outside the attempt's transaction so
// it is visible while the job runs, and off a background context so a job on its
// dying deadline still delivers its last checkpoint. A write left undecided — the
// partition's leader went while it replicated — is sent again: the coordinator
// applies a beat idempotently, so a copy that did land does no harm.
func (n *workerNode) sendBeat(ctx context.Context, b beatEnvelope) error {
	n.reports.note(b)
	bctx := context.WithoutCancel(ctx)
	var err error
	for try := range beatRetries {
		if _, err = n.beats.Append(bctx, []beatEnvelope{b}); !errors.Is(err, dswire.ErrWriteUndecided) && !belowFloor(err) {
			break
		}
		time.Sleep(time.Duration(try+1) * 100 * time.Millisecond)
	}
	if err != nil {
		return fmt.Errorf("wings: send progress for job %s: %w", b.Job, err)
	}
	return nil
}

// run serves the worker's job and nested queues until ctx is cancelled or the
// machine is taken back. Each queue is read continuously; each job runs on its
// own goroutine, taking a slot when running and yielding it while waiting (slots.go).
func (n *workerNode) run(ctx context.Context) error {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	go n.tailControl(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { n.serve(ctx, n.jobs, false) })
	wg.Go(func() { n.serve(ctx, n.nested, true) })
	wg.Wait()
	return nil
}

// tailControl follows the coordinator's word about jobs already here — answers
// and cancellations — from the end of the stream, since older records concern
// attempts long gone.
func (n *workerNode) tailControl(ctx context.Context) {
	info, err := n.control.Info(ctx)
	if err != nil {
		if ctx.Err() == nil {
			n.log.Warn("wings: cannot follow the coordinator's cancellations", "err", err)
		}
		return
	}
	from := info.Newest + 1

	for ctx.Err() == nil {
		readCtx, cancel := context.WithTimeout(ctx, pollInterval)
		recs, err := n.control.ReadBlocking(readCtx, from, 64)
		expired := readCtx.Err() != nil
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if !expired {
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Second):
				}
			}
			continue
		}
		for _, r := range recs {
			from = r.Offset + 1
			if r.Record.Answer != nil {
				n.answer(r.Record)
				continue
			}
			if r.Record.HandBack {
				if r.Record.GiveUp > 0 {
					select {
					case n.giveUpSlots <- r.Record.GiveUp:
					default:
					}
				}
				n.handBack(r.Record.Job, r.Record.Attempt)
				continue
			}
			if r.Record.Report {
				go n.report(ctx)
				continue
			}
			if r.Record.Shed > 0 {
				n.shed(r.Record.Shed, r.Record.Prefer)
				continue
			}
			n.stopAttempt(r.Record)
		}
	}
}

// watchPreemption runs the machine's preemption check until it says the cloud
// is taking the machine back, and calls leave once. A check that fails is not a
// preemption and is run again. See [PreemptionCheckEnv].
func (n *workerNode) watchPreemption(ctx context.Context, check string) {
	for ctx.Err() == nil {
		out, err := shellCommand(ctx, check).Output()
		if ctx.Err() != nil {
			return
		}
		if err == nil && strings.EqualFold(strings.TrimSpace(string(out)), "TRUE") {
			n.leave()
			return
		}
		if err != nil {
			n.log.Debug("wings: could not ask about preemption", "err", err)
		}
		sleepCtx(ctx, 2*time.Second)
	}
}

// leave tells the coordinator this worker is going so its jobs move now, refuses
// new ones, and ends the attempts running here.
func (n *workerNode) leave() {
	n.log.Warn("wings: this machine is being taken back; handing its work over")
	n.leaving.Store(true)
	if _, err := n.beats.Append(context.Background(), []beatEnvelope{{Leaving: true}}); err != nil {
		n.log.Error("wings: could not tell the coordinator this worker is leaving", "err", err)
	}
	n.runMu.Lock()
	cancels := make([]context.CancelCauseFunc, 0, len(n.running))
	for _, cancel := range n.running {
		cancels = append(cancels, cancel)
	}
	n.runMu.Unlock()
	cause := errors.New("wings: this worker's machine is being taken back")
	for _, cancel := range cancels {
		cancel(cause)
	}
}

// waitingForSlot records whether s's woken thread is waiting for a slot.
func (n *workerNode) waitingForSlot(s *jobSlot, waiting bool) {
	n.runMu.Lock()
	defer n.runMu.Unlock()
	if !waiting {
		delete(n.slotWaiters, s)
		return
	}
	if n.slotWaiters == nil {
		n.slotWaiters = map[*jobSlot]struct{}{}
	}
	n.slotWaiters[s] = struct{}{}
}

// attemptKey names one attempt of one job.
func attemptKey(job string, attempt int) string { return job + "/" + strconv.Itoa(attempt) }

// startAttempt registers an attempt as here and returns the context to wait for
// slots and run it under, which a coordinator cancellation ends. An attempt
// stopped before it arrived is cancelled at once.
func (n *workerNode) startAttempt(ctx context.Context, job jobEnvelope) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	key := attemptKey(job.ID, job.Attempt)
	n.runMu.Lock()
	if n.running == nil {
		n.running = map[string]context.CancelCauseFunc{}
	}
	n.running[key] = cancel
	why, early := n.stopped[key]
	delete(n.stopped, key)
	n.runMu.Unlock()
	if early {
		n.log.Info("wings: not starting a job the coordinator already stopped", "job", job.ID, "attempt", job.Attempt, "why", why)
		cancel(fmt.Errorf("wings: the coordinator stopped this job: %s", why))
	}
	return ctx, func() {
		n.runMu.Lock()
		delete(n.running, key)
		delete(n.answers, key)
		n.runMu.Unlock()
		cancel(nil)
	}
}

// startRun registers one run of an attempt and returns the context it runs
// under, which [workerNode.endRun] ends without ending the attempt.
func (n *workerNode) startRun(ctx context.Context, job jobEnvelope) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	key := attemptKey(job.ID, job.Attempt)
	n.runMu.Lock()
	if n.loaded == nil {
		n.loaded = map[string]context.CancelCauseFunc{}
	}
	n.loaded[key] = cancel
	n.runMu.Unlock()
	return ctx, func() {
		n.runMu.Lock()
		delete(n.loaded, key)
		n.runMu.Unlock()
		cancel(nil)
	}
}

// endRun ends an attempt's current run with cause, reporting whether one was
// running.
func (n *workerNode) endRun(job string, attempt int, cause error) bool {
	n.runMu.Lock()
	cancel := n.loaded[attemptKey(job, attempt)]
	n.runMu.Unlock()
	if cancel == nil {
		return false
	}
	cancel(cause)
	return true
}

// cancelAttempt ends a running attempt with cause.
func (n *workerNode) cancelAttempt(job string, attempt int, cause error) {
	n.runMu.Lock()
	cancel := n.running[attemptKey(job, attempt)]
	n.runMu.Unlock()
	if cancel != nil {
		cancel(cause)
	}
}

// stopAttempt ends an attempt the coordinator no longer wants, or marks it so it
// is refused if it reaches the queue later.
func (n *workerNode) stopAttempt(c controlEnvelope) {
	why := c.Why
	if why == "" {
		why = "nobody is waiting for it"
	}
	key := attemptKey(c.Job, c.Attempt)
	n.runMu.Lock()
	cancel, ok := n.running[key]
	if !ok {
		if n.stopped == nil {
			n.stopped = map[string]string{}
		}
		n.stopped[key] = why
	}
	n.runMu.Unlock()
	if !ok {
		return
	}
	n.log.Info("wings: stopping a job the coordinator no longer wants", "job", c.Job, "attempt", c.Attempt, "why", why)
	cancel(fmt.Errorf("wings: the coordinator stopped this job: %s", why))
}

// serve runs the jobs on one queue as they arrive, each on its own goroutine.
// The loop ends when the machine is taken back: nothing is reported or taken
// after that, since a late result could beat the coordinator's move.
func (n *workerNode) serve(ctx context.Context, queue *dsclient.Stream[jobEnvelope], nested bool) {
	info, err := queue.Info(ctx)
	if err != nil {
		if ctx.Err() == nil {
			n.log.Warn("wings: cannot read the worker's queue", "err", err)
		}
		return
	}
	from := max(info.Oldest, 0)

	for ctx.Err() == nil && !n.leaving.Load() {
		readCtx, cancel := context.WithTimeout(ctx, pollInterval)
		recs, err := queue.ReadBlocking(readCtx, from, 64)
		expired := readCtx.Err() != nil
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if !expired {
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Second):
				}
			}
			continue
		}
		for _, r := range recs {
			from = r.Offset + 1
			go n.runJob(ctx, r.Record)
		}
	}
}

// runJob runs one job in a slot and reports its result.
// waitPreempt names a preempted thread's wait in a beat, so the coordinator
// counts it as blocked — off its worker's load and off the watchdog — until it
// reloads, the same as a channel-blocked one.
const waitPreempt = "preempt"

// reloadPlan tells runJob to reload the same attempt in place rather than hand
// its result to the coordinator. A channel eviction waits for a value first; a
// preemption only gets back in line for a slot.
type reloadPlan struct {
	wait  flow.Wait
	watch bool
}

func (n *workerNode) runJob(ctx context.Context, job jobEnvelope) {
	slot := &jobSlot{n: n, job: job, weight: jobWeight(job.Func, n.slots.size(), thisMachine())}
	defer n.reports.forget(job.ID, job.Attempt)
	ctx, finish := n.startAttempt(ctx, job)
	defer finish()
	if err := slot.take(ctx, false); err != nil {
		return
	}
	for {
		res, plan := n.runOne(ctx, job, slot)
		slot.give()
		if n.leaving.Load() {
			return
		}
		// Worker-owned reload: the footprint is gone but the job stays here. An
		// eviction holds a node-local watch on its channel and reloads when the value
		// arrives; a preemption just gets back in line for a slot. The coordinator is
		// told (Evicted) for its picture but never drives the reload. Only an
		// eviction whose channel went away falls back to handing the yield over.
		if plan != nil {
			b := beatEnvelope{Job: job.ID, Attempt: job.Attempt, Evicted: true, Wait: waitPreempt}
			if plan.watch {
				b.Wait, b.Channel = plan.wait.On, plan.wait.Channel
			}
			n.beat(ctx, b)
			var werr error
			if plan.watch {
				werr = n.awaitChannelValue(ctx, plan.wait)
				if werr != nil && ctx.Err() == nil {
					n.log.Warn("wings: lost the watch on an evicted job's channel; handing its wait to the coordinator",
						"job", job.ID, "channel", plan.wait.Channel, "err", werr)
				}
			}
			if werr == nil {
				n.clearOpen(job.ID)
				if err := slot.take(ctx, true); err != nil {
					return
				}
				slot.evicting.Store(false)
				// Resume from the latest committed checkpoint, so a preempted compute
				// thread makes progress across reloads rather than restarting.
				if cp := slot.lastCheckpoint(); cp != nil {
					job.Checkpoint = cp
				}
				n.beat(ctx, beatEnvelope{Job: job.ID, Attempt: job.Attempt, Woke: true})
				continue
			}
		}
		if res.lost {
			return
		}
		if _, err := patiently(context.WithoutCancel(ctx), belowFloor, func() ([]int64, error) {
			return n.out.Append(context.WithoutCancel(ctx), []resultEnvelope{res})
		}); err != nil && ctx.Err() == nil {
			n.log.Error("wings: could not deliver a result", "job", job.ID, "err", err)
		}
		return
	}
}

// beat reports one transition, logging rather than failing the job if it cannot.
func (n *workerNode) beat(ctx context.Context, b beatEnvelope) {
	if err := n.sendBeat(ctx, b); err != nil {
		n.log.Debug("wings: could not report a job transition", "job", b.Job, "err", err)
	}
}

// clearOpen forgets a job's declared output streams so a reload of the same
// attempt may re-declare them; ensureStream is idempotent, so re-opening the
// streams still there is safe.
func (n *workerNode) clearOpen(job string) {
	n.openMu.Lock()
	defer n.openMu.Unlock()
	for stream := range n.open {
		if strings.Contains(stream, job) {
			delete(n.open, stream)
		}
	}
}

func (n *workerNode) runOne(ctx context.Context, job jobEnvelope, slot *jobSlot) (res resultEnvelope, plan *reloadPlan) {
	res.ID = job.ID
	res.Attempt = job.Attempt

	if n.leaving.Load() {
		res.Error = "wings: this worker's machine is being taken back; the job was not started"
		return res, nil
	}

	// The function's own bound wins over the cluster default; a function this
	// worker lacks is left to Execute to refuse.
	timeout := n.timeout
	if bounds, ok := flow.BoundsOf(job.Func); ok && bounds.Timeout > 0 {
		timeout = bounds.Timeout
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	ctx, end := n.startRun(ctx, job)
	defer end()

	// Progress and the last attempt's checkpoint, installed for every job since
	// Heartbeat is always allowed and the checkpoint is what makes a redispatch cheap.
	txns := newAttemptTxns(n, job)
	var (
		returned, lost atomic.Bool
		lostOnce       sync.Once
	)
	txns.lost = func(err error) {
		if returned.Load() || ctx.Err() != nil {
			return
		}
		lostOnce.Do(func() {
			lost.Store(true)
			n.log.Warn("wings: a job can no longer commit what it writes; stopping it so it is moved now",
				"job", job.ID, "attempt", job.Attempt, "err", err)
			n.cancelAttempt(job.ID, job.Attempt, fmt.Errorf("wings: this attempt can no longer commit what it writes: %w", err))
			go n.beat(ctx, beatEnvelope{Job: job.ID, Attempt: job.Attempt, Lost: err.Error()})
		})
	}
	bounds, _ := flow.BoundsOf(job.Func)
	reports := newReportPump(bounds.Heartbeat, func(r flow.Report) {
		if err := n.sendBeat(ctx, beatEnvelope{Job: job.ID, Attempt: job.Attempt, Report: &r}); err != nil {
			n.log.Debug("wings: could not report a job's progress", "job", job.ID, "err", err)
		}
	})
	defer reports.stop()
	ctx = flow.WithProgress(ctx, progressOf{n, job.ID, job.Attempt, txns, slot, reports}, flow.Resume{
		Attempt: job.Attempt, Checkpoint: job.Checkpoint,
	})
	state := &jobState{id: job.ID, attempt: job.Attempt, priors: job.Priors, node: n, txns: txns}
	ctx = withJob(ctx, state)
	// The fleet's parallelism, so a thread fanning out here sizes to the fleet;
	// absent from an older coordinator or a bare call, flow falls back to this process.
	if job.Capacity > 0 {
		ctx = flow.WithMaxParallelism(ctx, job.Capacity)
	}
	// A thread this job forks is the cluster's to place (nested.go); a waiting
	// thread yields the job's slot (slots.go).
	placer := nestedPlacer{n: n, job: state}
	// From now, not from when the job was appended, so time queued behind others
	// is not counted against the work.
	if err := n.sendBeat(ctx, beatEnvelope{Job: job.ID, Attempt: job.Attempt, Started: true}); err != nil {
		n.log.Warn("wings: could not report a job as started", "job", job.ID, "err", err)
	}

	// A panicking work function costs one job, not the worker.
	defer func() {
		if r := recover(); r != nil {
			buf := make([]byte, 8192)
			buf = buf[:runtime.Stack(buf, false)]
			n.log.Error("wings: work function panicked", "fn", job.Func, "job", job.ID, "panic", r)
			returned.Store(true)
			txns.abandonAll(ctx)
			res = resultEnvelope{ID: job.ID, Attempt: job.Attempt,
				Error: fmt.Sprintf("wings: %s panicked: %v\n\n%s", job.Func, r, buf)}
		}
	}()

	// Run as the thread it is, from the coordinator's copy of the last attempt's
	// history, so a retry replays what its predecessor did. One attempt per
	// dispatch: whether and where to retry is the coordinator's call. A thread of
	// run code is reached by replaying its ancestors (lineage.go).
	runOpts := []flow.RunOption{
		flow.WithStore(&historyStore{txns: txns, job: job.ID, attempt: job.Attempt}),
		flow.WithPlacer(placer), flow.WithParker(slot),
		flow.WithLogHost(nodeLogs{txns: txns}),
		flow.WithLogLevel(logLevel),
		flow.WithBlockingBeat(blockingBeat(txns.budget, n.commitInterval)),
		flow.Once(),
	}
	var payload []byte
	var err error
	if len(job.Lineage) > 0 {
		payload, err = flow.RunLineage(ctx, runOf(job), job.Root, job.Lineage, runOpts...)
	} else {
		payload, err = flow.RunThread(ctx, runOf(job), threadOf(job), job.Func, job.Payload, runOpts...)
	}
	returned.Store(true)
	// Commit what the attempt wrote before its answer leaves; a failed commit is
	// the attempt failing.
	if cerr := txns.finishAll(ctx); cerr != nil && err == nil {
		err = cerr
	}
	if lost.Load() {
		res.lost = true
		return res, nil
	}
	if err != nil {
		// Reloaded in place by the worker, not handed to the coordinator: a channel
		// eviction (watch the channel first) or a preemption (just take a slot again).
		if w, ok := evictedWaitOf(ctx, err); ok {
			res.Yield = yieldOf(ctx, err)
			return res, &reloadPlan{wait: w, watch: true}
		}
		if preemptedOf(ctx, err) {
			return res, &reloadPlan{}
		}
		// A yield, not an answer: run again later, and when. See yield.go.
		if y := yieldOf(ctx, err); y != nil {
			res.Yield = y
			return res, nil
		}
		res.Error = err.Error()
		// Name the function and bound rather than a bare "deadline exceeded"; the
		// parent's own cancellation (a shutdown) is excluded.
		if timeout > 0 && errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil {
			res.Error = fmt.Sprintf("wings: %s exceeded its %s timeout", job.Func, timeout)
		}
		// Likewise a coordinator stop, rather than "context canceled".
		if cause := context.Cause(ctx); cause != nil && errors.Is(err, context.Canceled) && cause != context.Canceled {
			res.Error = cause.Error()
		}
		return res, nil
	}
	// Refused here, where the job pays, rather than as an uncarryable read on the
	// coordinator that looks like a dropped connection.
	if len(payload) > maxResult {
		res.Error = fmt.Sprintf("wings: the result of %s is %d bytes, more than a result may be (%d); "+
			"stream output this size over a flow.Channel rather than returning it", job.Func, len(payload), maxResult)
		return res, nil
	}
	res.Payload = payload
	return res, nil
}

// servedBroker is a broker a worker process stands up for itself, with the gRPC
// server that lets the coordinator in. In-process targets need none.
type servedBroker struct {
	broker *embed.InProcess
	client *dsclient.Client
	srv    *grpc.Server
	lis    net.Listener
}

func startServedBroker(dir, listen string, log *slog.Logger, mp metric.MeterProvider, extra ...grpc.ServerOption) (*servedBroker, error) {
	b, err := embed.StartInProcess(embed.InProcessConfig{Dir: dir, Logger: streamLogger(log),
		MeterProvider: mp, MetricStreamAttributes: streamGroupAttrs})
	if err != nil {
		return nil, fmt.Errorf("wings: start broker: %w", err)
	}
	srv, lis, err := serveBroker(b.Service(), listen, log, mp, extra...)
	if err != nil {
		_ = b.Close()
		return nil, err
	}
	return &servedBroker{broker: b, client: dsclient.Wrap(b.Client()), srv: srv, lis: lis}, nil
}

// serveBroker stands up a gRPC server for a durable-streams service on listen,
// so another process can reach it, recording its RPCs into mp if not nil. Used
// for a worker's own broker and, in shared-broker mode, for the coordinator's
// engine.
func serveBroker(service protos.DurableStreamsServer, listen string, log *slog.Logger, mp metric.MeterProvider, extra ...grpc.ServerOption) (*grpc.Server, net.Listener, error) {
	lis, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, nil, fmt.Errorf("wings: listen on %s: %w", listen, err)
	}
	opts := []grpc.ServerOption{grpc.MaxRecvMsgSize(maxMessage), grpc.MaxSendMsgSize(maxMessage)}
	if o, err := rpcMetrics(mp); err != nil {
		_ = lis.Close()
		return nil, nil, err
	} else if o != nil {
		opts = append(opts, o)
	}
	srv := grpc.NewServer(append(opts, extra...)...)
	protos.RegisterDurableStreamsServer(srv, service)
	go func() {
		if err := srv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			log.Error("wings: broker server stopped", "err", err)
		}
	}()
	return srv, lis, nil
}

func (s *servedBroker) addr() string { return s.lis.Addr().String() }

// workerStore is where a worker keeps its streams: the coordinator's engine,
// dialed over WINGS_BROKER in shared-broker mode and holding no data of its own,
// or a served broker of its own otherwise, recording into mp and, if contact is
// set, into contact. It returns a client, the address to announce, and a close.
func workerStore(log *slog.Logger, mp metric.MeterProvider, contact *contactWatch) (*dsclient.Client, string, func(), error) {
	if broker := os.Getenv(envBroker); broker != "" {
		backend, err := dialWorker(broker)
		if err != nil {
			return nil, "", nil, fmt.Errorf("wings: dial shared broker %s: %w", broker, err)
		}
		return dsclient.Wrap(backend), broker, func() { _ = backend.Close() }, nil
	}

	dir := os.Getenv(envDir)
	if dir == "" {
		// Only when started by hand: the coordinator always sets WINGS_DIR.
		dir = defaultWorkerDataDir
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, "", nil, fmt.Errorf("wings: worker data dir: %w", err)
	}
	listen := os.Getenv(envListen)
	if listen == "" {
		listen = "127.0.0.1:0"
	}
	var extra []grpc.ServerOption
	if contact != nil {
		extra = contact.serverOptions()
	}
	b, err := startServedBroker(dir, listen, log, mp, extra...)
	if err != nil {
		return nil, "", nil, err
	}
	return b.client, b.addr(), func() { _ = b.close() }, nil
}

func (s *servedBroker) close() error {
	if s == nil {
		return nil
	}
	if s.srv != nil {
		s.srv.GracefulStop()
	}
	// The client wraps the broker's backend, which Close also releases, so only
	// one of them may do it.
	return s.broker.Close()
}

// isWorkerProcess reports whether wings started this process as a worker.
func isWorkerProcess() bool { return os.Getenv(envMode) == modeWorker }

// slotsFromEnv is how many threads this worker process runs, as its coordinator
// set it.
func slotsFromEnv() int {
	concurrency, _ := strconv.Atoi(os.Getenv(envConcurrency))
	var s jobShape
	s.cpus, _ = strconv.ParseFloat(os.Getenv(envCPUsPerJob), 64)
	s.cores, _ = strconv.ParseFloat(os.Getenv(envCoresPerJob), 64)
	s.memGB, _ = strconv.ParseFloat(os.Getenv(envMemPerJob), 64)
	return workerSlots(concurrency, s, thisMachine())
}

// fillMaxFromEnv is the most slots a worker filling its CPUs may grow to: two
// per CPU, or what it was sized to if more, within what WINGS_MEM_PER_JOB allows.
func fillMaxFromEnv(slots int) int {
	m := thisMachine()
	n := max(slots, 2*m.CPUs)
	if memGB, _ := strconv.ParseFloat(os.Getenv(envMemPerJob), 64); memGB > 0 {
		n = min(n, workerSlots(0, jobShape{memGB: memGB}, m))
	}
	return n
}

// runWorkerProcess is what a worker binary does instead of returning from
// [Start]: it serves until the process is killed.
func runWorkerProcess(ctx context.Context, log *slog.Logger) error {
	concurrency := slotsFromEnv()
	jobTimeout, _ := time.ParseDuration(os.Getenv(envJobTimeout))
	commitInterval, _ := time.ParseDuration(os.Getenv(envCommitInterval))
	preemptAfter, _ := time.ParseDuration(os.Getenv(envPreemptAfter))
	if v, err := strconv.Atoi(os.Getenv(envCompression)); err == nil {
		streamCompression = dswire.Compression(v)
	}
	if v, err := strconv.Atoi(os.Getenv(envLogLevel)); err == nil {
		logLevel = slog.Level(v)
	}
	if v, err := strconv.ParseInt(os.Getenv(envLogBytes), 10, 64); err == nil {
		logBudgetBytes = v
	}
	id := os.Getenv(envWorkerID)
	if id == "" {
		id = "worker"
	}
	dumpGoroutinesOnSignal(log)

	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { log.Debug("wings: metrics", "err", err) }))
	metrics, err := newWorkerMetrics(workerStatsInterval)
	if err != nil {
		return fmt.Errorf("wings: worker metrics: %w", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = metrics.shutdown(ctx)
	}()

	// Three ways a worker gets its streams. In p2p mode it runs its own node of
	// the replicated cluster, joining the coordinator. Otherwise it dials the
	// coordinator's shared engine, or stands up a served broker of its own.
	var (
		client     *dsclient.Client
		addr       string
		closeStore func()
		contact    *contactWatch
	)
	ctx, orphaned := context.WithCancelCause(ctx)
	defer orphaned(nil)
	if after, _ := time.ParseDuration(os.Getenv(envOrphanAfter)); after > 0 && os.Getenv(envP2PJoin) == "" && os.Getenv(envBroker) == "" {
		contact = newContactWatch(time.Now())
		go watchOrphan(ctx, contact, after, min(time.Minute, after/4), log, func() {
			stopMachine(os.Getenv(StopMachineEnv), log)
			orphaned(errOrphaned)
		})
	}
	if os.Getenv(envP2PJoin) != "" {
		var wn *p2pNode
		if wn, err = startWorkerP2PNode(ctx, id, log, metrics.provider); err != nil {
			return err
		}
		client, addr, closeStore = wn.client, wn.peerAddr, wn.close
	} else if client, addr, closeStore, err = workerStore(log, metrics.provider, contact); err != nil {
		return err
	}
	defer closeStore()

	n, err := newWorkerNode(ctx, client, id, concurrency, jobTimeout, commitInterval, log)
	if err != nil {
		return err
	}
	n.p2p = os.Getenv(envP2PJoin) != ""
	if !n.p2p && os.Getenv(envBroker) == "" {
		n.txBudget = defaultTxBudget
	}
	n.preemptAfter = preemptAfter

	if check := os.Getenv(PreemptionCheckEnv); check != "" {
		go n.watchPreemption(ctx, check)
	}
	fill := os.Getenv(envFillCPU) != ""
	if fill {
		n.maxSlots.Store(int64(fillMaxFromEnv(concurrency)))
	}
	// Only a worker process reports: an in-process worker would report the
	// coordinator's process as its own.
	go n.reportStats(ctx)
	if fill {
		go n.fillCPU(ctx, fillMaxFromEnv(concurrency))
	}
	if err := metrics.attach(n); err != nil {
		n.log.Warn("wings: worker metrics are off", "err", err)
	}

	// The parent reads this to know the worker is up, so it must be first on
	// stdout and flushed before anything blocks.
	fmt.Fprintln(os.Stdout, readyPrefix+addr)

	n.log.Info("wings: worker serving", "addr", addr, "concurrency", n.slots.size())
	err = n.run(ctx)
	if cause := context.Cause(ctx); errors.Is(cause, errOrphaned) {
		return cause
	}
	if n.leaving.Load() {
		// Taken back: stay up until the machine goes, so the coordinator can
		// finish copying what the jobs here wrote.
		n.log.Info("wings: no longer taking work; serving what was written here until the machine goes")
		<-ctx.Done()
		return nil
	}
	return err
}
