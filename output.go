package wings

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ligustah/durable_streams/dsclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ligustah/wings/flow"
	"github.com/ligustah/wings/flow/protos"
)

// Getting a job's streams off a worker onto the coordinator, and back when the
// job moves. Everything an attempt writes — history, recordings, and shared-channel
// outboxes — it writes inside its transaction, so it all comes home as the
// attempt's transactions (pull.go); a [dsclient.MirrorSet] only watches worker
// catalogs, to subscribe a worker to a channel when its outbox appears, and makes
// the copies the other way onto the worker a retry runs on (hydrate). No
// bookkeeping: where a copy has reached lives at the destination, re-derived from
// stream names.

const (
	// outputSet names the mirror's consumer group, so a restarted coordinator
	// resumes its copies rather than remaking them.
	outputSet = "wings.outputs"

	// outputDiscover is the fallback fleet re-list interval; the set otherwise
	// follows each worker's catalog live.
	outputDiscover = 5 * time.Minute

	// outputDrain bounds how long taking work off a worker waits for its copy to
	// catch up.
	outputDrain = 15 * time.Second

	// outputPoll is how often that wait looks again.
	outputPoll = 50 * time.Millisecond

	// outputWait bounds how long a reader waits for output still on its way
	// behind the handle that named it.
	outputWait = 2 * time.Minute

	// outputAppend bounds one append to a worker's own storage — a net under a
	// broker that has stopped answering.
	outputAppend = 30 * time.Second
)

const (
	// recordingPrefix is a job's event log. See recording.go.
	recordingPrefix = "wings.replay."
	// priorPrefix holds a previous attempt's log on the worker running the next
	// one, out of reach of the mirror carrying that worker's output the other
	// way — two mirrors on one destination fence each other.
	priorPrefix = "wings.prior."
)

// outputName is one output's stream name, taken apart. The name carries whose
// it is, which attempt wrote it, and what the job called it, so no register of
// outputs is needed.
type outputName struct {
	Prefix  string
	Job     string
	Attempt int
	Name    string
}

func (o outputName) String() string {
	if o.Prefix == chanvalPrefix || o.Prefix == chanconsPrefix || o.Prefix == blobPrefix {
		// A channel stream is named by its id alone, and a blob by its hash: no job,
		// no attempt.
		return o.Prefix + streamPart(o.Name)
	}
	return o.Prefix + streamPart(o.Job) + "." + strconv.Itoa(o.Attempt) + "." + streamPart(o.Name)
}

// in returns the same output under another prefix.
func (o outputName) in(prefix string) outputName { o.Prefix = prefix; return o }

// parseOutput takes a stream name apart and reports whether it is one of ours.
func parseOutput(stream string) (outputName, bool) {
	for _, prefix := range []string{chanvalPrefix, chanconsPrefix, blobPrefix} {
		if rest, ok := strings.CutPrefix(stream, prefix); ok {
			// Stable channel stream: the id alone, with no job or attempt, so the
			// job/attempt filters (dropOutputsOf, per-job pulledLevel) skip it — it is
			// shared across a channel's life and must not be dropped on a move.
			return outputName{Prefix: prefix, Name: rest}, true
		}
	}
	for _, prefix := range []string{recordingPrefix, historyPrefix, priorPrefix} {
		rest, ok := strings.CutPrefix(stream, prefix)
		if !ok {
			continue
		}
		parts := strings.Split(rest, ".")
		if len(parts) != 3 {
			return outputName{}, false
		}
		attempt, err := strconv.Atoi(parts[1])
		if err != nil {
			return outputName{}, false
		}
		return outputName{Prefix: prefix, Job: parts[0], Attempt: attempt, Name: parts[2]}, true
	}
	return outputName{}, false
}

// streamPart maps everything outside [A-Za-z0-9_-] to an underscore, so a
// caller's output name is safe to join with dots. It defers to [flow.StreamPart]
// so a channel's streams have one name whether flow or the engine names them.
func streamPart(s string) string { return flow.StreamPart(s) }

// jobOutput stands up a stream for [Record] on the worker the coordinator will
// keep it from.
func jobOutput(ctx context.Context, prefix, name string) (*dsclient.Client, string, error) {
	if name == "" {
		return nil, "", errors.New("wings: this needs a name")
	}
	j := jobFrom(ctx)
	if j == nil {
		return nil, "", errors.New("wings: this was called outside a work function; " +
			"it belongs to a job, and there is no job here")
	}
	stream := outputName{Prefix: prefix, Job: j.id, Attempt: j.attempt, Name: name}.String()
	client, err := j.node.declareOutput(ctx, stream, name)
	if err != nil {
		return nil, "", err
	}
	return client, stream, nil
}

// ensureStream creates a stream if it is not already there.
func ensureStream(ctx context.Context, client *dsclient.Client, name string) error {
	ok, err := flow.StreamExists(ctx, client, name)
	if err != nil {
		return fmt.Errorf("wings: check %s: %w", name, err)
	}
	if ok {
		return nil
	}
	if err := createStream(ctx, client, name); err != nil {
		return fmt.Errorf("wings: create %s: %w", name, err)
	}
	return nil
}

// createStream creates name with the cluster's settings.
func createStream(ctx context.Context, client *dsclient.Client, name string) error {
	return retryUnanswered(ctx, func() error { return client.CreateStream(ctx, name, streamConfig()) })
}

// unansweredRetries bounds how often a change the controller did not answer in
// time, or turned away unsubmitted, is sent again.
const unansweredRetries = 5

// retryUnanswered runs op again while ctx is live and op fails with
// DeadlineExceeded or Unavailable: a stalled controller may or may not have
// applied the change, one without a leader to take it (Unavailable) did not,
// and sending the same declaration again is a no-op once it has.
func retryUnanswered(ctx context.Context, op func() error) error {
	var err error
	for try := range unansweredRetries {
		err = op()
		if c := status.Code(err); c != codes.DeadlineExceeded && c != codes.Unavailable || ctx.Err() != nil {
			return err
		}
		if !sleepCtx(ctx, reconnectBackoff(try+1)) {
			return err
		}
	}
	return err
}

// awaitStream waits for a stream that is still expected to arrive — the handle
// travels ahead of what it names. expect is false for a dead attempt's handle,
// whose output will never arrive.
func awaitStream(ctx context.Context, client *dsclient.Client, name string, expect bool) error {
	deadline := ctx
	if expect {
		var cancel context.CancelFunc
		deadline, cancel = context.WithTimeout(ctx, outputWait)
		defer cancel()
	}
	for {
		ok, err := client.StreamExists(deadline, name)
		if err == nil && ok {
			return nil
		}
		if err != nil && ctx.Err() != nil {
			return fmt.Errorf("wings: check %s: %w", name, err)
		}
		if !expect {
			return fmt.Errorf("wings: %s is not here; it was discarded, or it never arrived", name)
		}
		select {
		case <-deadline.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("wings: %s has not arrived after %s; the worker that wrote "+
				"it may have gone before its output was copied", name, outputWait)
		case <-time.After(outputPoll):
		}
	}
}

// startOutputMirror watches the fleet's catalogs so a worker's outbox, when it
// appears, subscribes that worker to the channel's canonical stream. It copies
// nothing home — everything a job writes comes by the transaction pull (pull.go) —
// but the pull cannot see a pure receiver's outbox, which writes no record, so the
// subscription is noticed here instead.
func (c *Cluster) startOutputMirror() error {
	client, err := c.sharedClient()
	if err != nil {
		return err
	}
	h, err := client.NewMirrorSet(outputSet, dsclient.MirrorSet{
		LiveSources: func(context.Context) ([]dsclient.MirrorSource, error) {
			return c.mirrorSources(client), nil
		},
		Create:   true,
		Discover: outputDiscover,
		Select: func(cand dsclient.MirrorCandidate) (dsclient.MirrorTarget, error) {
			// Everything a job writes is written inside the attempt's transaction and
			// comes home by the transaction pull (pull.go), so the set copies nothing.
			// It watches worker catalogs for one thing the pull cannot drive: a reader
			// needs the writer's values pushed to its worker, and a reader — only a
			// reader, never the writer — creates the channel's consume stream as it
			// links. So the value stream is pushed to a worker when its consume stream
			// appears here; pushing it to the writer's own worker, which appends those
			// same values, would be a mirror loop.
			if o, ok := parseOutput(cand.Stream); ok && o.Prefix == chanconsPrefix && !c.wasDropped(cand.Stream) {
				c.subscribeChannel(cand.Source, o.Name)
			}
			if sum, ok := strings.CutPrefix(cand.Stream, blobWantPrefix); ok {
				c.pushBlob(cand.Source, sum)
			}
			return dsclient.MirrorTarget{}, dsclient.ErrSkipStream
		},
		OnStreamError:       c.onOutputError,
		OnDiscoveryDegraded: c.onDiscoveryDegraded,
	})
	if err != nil {
		return fmt.Errorf("wings: set up output storage: %w", err)
	}
	c.outputs = h

	c.wg.Go(func() {
		if err := h.Run(c.ctx); err != nil && c.ctx.Err() == nil {
			c.log.Error("wings: stopped keeping output", "err", err)
		}
	})
	return nil
}

// mirrorSources is the fleet as the mirror should see it now. An in-process
// worker is left out: its writes already are the coordinator's copy.
// onOutputError logs one worker's trouble without stopping the set. A worker
// already out of the fleet, retired or lost, is expected to fail a pass that was
// under way when it left, so that says nothing.
func (c *Cluster) onOutputError(cand dsclient.MirrorCandidate, err error) error {
	if c.ctx.Err() != nil || errors.Is(err, context.Canceled) {
		return nil
	}
	if c.liveWorker(cand.Source) {
		c.log.Warn("wings: keeping worker output", "worker", cand.Source, "stream", cand.Stream, "err", err)
	}
	return nil
}

// onDiscoveryDegraded warns that a live worker's new streams are found only by
// polling, which silently adds minutes of lag on a fleet that retires idle
// machines.
func (c *Cluster) onDiscoveryDegraded(source string, err error) {
	if c.ctx.Err() == nil && c.liveWorker(source) {
		c.log.Warn("wings: cannot follow a worker's new streams; falling back to polling",
			"worker", source, "every", outputDiscover, "err", err)
	}
}

// liveWorker reports whether id is in the fleet and not known lost: a worker
// that said its machine is being taken back stays listed until it is reaped.
func (c *Cluster) liveWorker(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.ContainsFunc(c.workers, func(w *workerConn) bool { return w.id == id && !w.dead.Load() })
}

func (c *Cluster) mirrorSources(shared *dsclient.Client) []dsclient.MirrorSource {
	c.mu.Lock()
	defer c.mu.Unlock()

	var out []dsclient.MirrorSource
	for _, w := range c.workers {
		if w.client == shared {
			continue
		}
		out = append(out, dsclient.MirrorSource{Name: w.id, Client: w.client})
	}
	return out
}

// pokeOutputs tells the mirror the fleet changed, so a just-arrived machine is
// copied at once rather than after a discovery interval. Pokes coalesce.
func (c *Cluster) pokeOutputs() {
	if c.outputs != nil {
		c.outputs.Poke()
	}
}

// hydrate copies a job's earlier recordings from the coordinator onto the worker
// about to run it again — a moved job reads its predecessor's output through its
// own storage. One resumable pass: a stream already copied copies nothing.
func (c *Cluster) hydrate(ctx context.Context, w *workerConn, priors []Recording) error {
	if len(priors) == 0 {
		return nil
	}
	client, err := c.sharedClient()
	if err != nil {
		return err
	}
	if w.client == client {
		return nil // one engine; already where it needs to be
	}

	want := make(map[string]dsclient.MirrorTarget, len(priors))
	for _, rec := range priors {
		o, ok := parseOutput(rec.ID)
		if !ok {
			continue
		}
		source := o.in(recordingPrefix).String()
		batch, err := recordingBatch(ctx, client, source)
		if err != nil {
			return err
		}
		want[source] = dsclient.MirrorTarget{Name: rec.ID, Batch: batch}
	}
	if len(want) == 0 {
		return nil
	}

	return w.client.RunMirrorSet(ctx, outputSet, dsclient.MirrorSet{
		Sources:          []dsclient.MirrorSource{{Name: "coordinator", Client: client}},
		Create:           true,
		StopWhenCaughtUp: true,
		Batch:            recordBatch,
		// Enough tries to ride out a blip; past that the error comes to the set,
		// which gives up on one that fails the same way each time.
		Retry: dsclient.MirrorRetry{MaxAttempts: 8},
		OnStreamError: func(_ dsclient.MirrorCandidate, err error) error {
			if status.Code(err) == codes.ResourceExhausted {
				return err
			}
			return nil
		},
		Select: func(cand dsclient.MirrorCandidate) (dsclient.MirrorTarget, error) {
			target, ok := want[cand.Stream]
			if !ok {
				return dsclient.MirrorTarget{}, dsclient.ErrSkipStream
			}
			return target, nil
		},
	})
}

// recordingBatch is how many of a recording's records one copy transaction may
// carry: the mirror bounds a batch by count alone, and one over maxMessage never
// lands. Sized by the larger of its first and last record, as a recording's
// events tend to be alike; one that is not fails the copy rather than wedging it.
func recordingBatch(ctx context.Context, client *dsclient.Client, name string) (int, error) {
	raw, err := client.RawStream(name)
	if err != nil {
		return 0, err
	}
	info, err := raw.Info(ctx)
	if err != nil {
		return 0, err
	}
	largest := 1
	for _, at := range []int64{info.Oldest, info.NewestCommitted} {
		if at < 0 {
			continue
		}
		recs, err := raw.Read(ctx, at, 1)
		if err != nil {
			return 0, err
		}
		for _, r := range recs {
			largest = max(largest, len(r.Record))
		}
	}
	return min(max(txMaxBytes/largest, 1), recordBatch), nil
}

// hydrateHistory copies a job's last history onto the worker about to run its
// next attempt, under that attempt's name, so the retry replays to where its
// predecessor got and carries on under its own name.
func (c *Cluster) hydrateHistory(ctx context.Context, w *workerConn, job jobEnvelope) error {
	client, err := c.sharedClient()
	if err != nil {
		return err
	}
	attempt, ok, err := c.lastAttempt(ctx, job.ID, job.Attempt)
	if err != nil || !ok {
		return err
	}
	sources, err := historyStreams(ctx, client, job.ID, attempt)
	if err != nil {
		return err
	}
	// Each thread's history is its own stream; copy every one, keeping its thread
	// (the Name component) under the new attempt so the retry replays each thread.
	for _, source := range sources {
		o, _ := parseOutput(source)
		dest := outputName{Prefix: historyPrefix, Job: o.Job, Attempt: job.Attempt, Name: o.Name}.String()
		if err := w.client.RunMirror(ctx, "wings.hydrate."+dest, dsclient.MirrorSpec{
			From:             client,
			Source:           source,
			Dest:             dest,
			Create:           true,
			StopWhenCaughtUp: true,
			Batch:            recordBatch,
		}); err != nil {
			return err
		}
	}
	return nil
}

// hydrateChannels copies the canonical streams a moved job receives from onto the
// worker about to run its next attempt, before it is dispatched, so the replay
// reads its recorded receives from a local copy — rather than waiting for the
// push to be discovered once the job links its outbox, a wait that can outlast a
// heartbeat and move the job again. The catch-up copy is awaited on the same
// consumer group the live push uses, so the push later resumes from it rather than
// re-copying; subscribeChannel then keeps delivering new values. Nothing is copied
// into the job's own storage: the canonical stream stays the one durable copy, and
// the worker's copy is transient, as for any worker that uses the channel. The
// channels are read from the job's last history, where each receive names its own.
func (c *Cluster) hydrateChannels(ctx context.Context, w *workerConn, job jobEnvelope) error {
	client, err := c.sharedClient()
	if err != nil {
		return err
	}
	if c.cfg.P2P != nil || w.client == client {
		return nil // the worker follows the replicated stream directly (p2p), or shares the coordinator's broker
	}
	ids, err := c.receivedChannels(ctx, client, job)
	if err != nil || len(ids) == 0 {
		return err
	}
	for _, id := range ids {
		values := chanValues(id)
		ok, err := flow.StreamExists(ctx, client, values)
		if err != nil {
			return fmt.Errorf("wings: look for channel stream %s: %w", values, err)
		}
		if !ok {
			continue // nothing was put on it, so nothing to replay
		}
		if err := ensureStream(ctx, w.client, values); err != nil {
			return err
		}
		if err := w.client.RunMirror(ctx, pushGroup(w.id, id), dsclient.MirrorSpec{
			From:             client,
			Source:           values,
			Dest:             values,
			Create:           true,
			StopWhenCaughtUp: true,
			Batch:            recordBatch,
		}); err != nil {
			return fmt.Errorf("wings: pre-push channel %s to worker %s: %w", id, w.id, err)
		}
		// Keep delivering new values on the same group, which resumes where the
		// catch-up stopped.
		c.subscribeChannel(w.id, id)
	}
	return nil
}

// receivedChannels are the ids of the shared channels a job's last history shows
// it received from, each canonical stream named the way its receives name it.
// Every thread's history is scanned, since any thread of the run may have received.
func (c *Cluster) receivedChannels(ctx context.Context, client *dsclient.Client, job jobEnvelope) ([]string, error) {
	attempt, ok, err := c.lastAttempt(ctx, job.ID, job.Attempt)
	if err != nil || !ok {
		return nil, err
	}
	sources, err := historyStreams(ctx, client, job.ID, attempt)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var ids []string
	for _, source := range sources {
		st, err := eventStream[*protos.Event](client, source)
		if err != nil {
			return nil, err
		}
		for from := int64(0); ; {
			recs, err := st.Read(ctx, from, recordBatch)
			if err != nil {
				return nil, fmt.Errorf("wings: read history %s to find its channels: %w", source, err)
			}
			if len(recs) == 0 {
				break
			}
			for _, r := range recs {
				from = r.Offset + 1
				rv := r.Record.GetChannelRecv()
				if rv == nil || rv.GetChannel() == "" {
					continue
				}
				// A channel received from another run is recorded by its full id; one this
				// run created is recorded by its local name, qualified here as its
				// canonical stream is.
				id := rv.GetChannel()
				if !strings.Contains(id, "/") {
					id = job.Run + "/" + id
				}
				if !seen[id] {
					seen[id] = true
					ids = append(ids, id)
				}
			}
		}
	}
	return ids, nil
}

// lastAttempt is the highest attempt of job with any history on the coordinator,
// before the one given (any attempt when before is negative); ok is false when
// the job has none home yet.
func (c *Cluster) lastAttempt(ctx context.Context, job string, before int) (int, bool, error) {
	client, err := c.sharedClient()
	if err != nil {
		return 0, false, err
	}
	names, err := client.ListStreams(ctx)
	if err != nil {
		return 0, false, fmt.Errorf("wings: look for the history of job %s: %w", job, err)
	}
	last, found := -1, false
	for _, name := range names {
		o, ok := parseOutput(name)
		if !ok || o.Prefix != historyPrefix || o.Job != streamPart(job) || (before >= 0 && o.Attempt >= before) {
			continue
		}
		if o.Attempt > last {
			last, found = o.Attempt, true
		}
	}
	return last, found, nil
}

// historyStreams are the names of every thread's history stream for one attempt
// of a job, on the coordinator.
func historyStreams(ctx context.Context, client *dsclient.Client, job string, attempt int) ([]string, error) {
	names, err := client.ListStreams(ctx)
	if err != nil {
		return nil, fmt.Errorf("wings: look for the history of job %s: %w", job, err)
	}
	var out []string
	for _, name := range names {
		o, ok := parseOutput(name)
		if !ok || o.Prefix != historyPrefix || o.Job != streamPart(job) || o.Attempt != attempt {
			continue
		}
		out = append(out, name)
	}
	return out, nil
}

// drainOutputs waits, bounded and best-effort, for the coordinator's copies of
// what a worker holds to be as complete as the worker's own, before it stops
// being readable. Everything a job writes comes home by the transaction pull
// (pull.go), so this waits on the pulled level. Both callers have already stopped
// sending the worker work.
func (c *Cluster) drainOutputs(ctx context.Context, from *workerConn, job string) {
	client, err := c.sharedClient()
	if err != nil || from == nil || from.client == client {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, outputDrain)
	defer cancel()

	for {
		level, err := c.pulledLevel(ctx, from, job)
		if err != nil || level {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(outputPoll):
		}
	}
}

// priorsOf finds a job's earlier attempts' logs on the coordinator, oldest
// first, each named as the worker about to run the retry will find it: under the
// prior namespace for a worker with its own storage, or in place in process.
func (c *Cluster) priorsOf(ctx context.Context, w *workerConn, job string) ([]Recording, error) {
	client, err := c.sharedClient()
	if err != nil {
		return nil, err
	}
	lands := priorPrefix
	if w.client == client {
		lands = recordingPrefix
	}
	names, err := client.ListStreams(ctx)
	if err != nil {
		return nil, fmt.Errorf("wings: look for what job %s recorded: %w", job, err)
	}
	var out []Recording
	for _, name := range names {
		o, ok := parseOutput(name)
		if !ok || o.Prefix != recordingPrefix || o.Job != streamPart(job) {
			continue
		}
		out = append(out, Recording{
			Name:    o.Name,
			ID:      o.in(lands).String(),
			Attempt: o.Attempt,
		})
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j].Attempt < out[j-1].Attempt; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out, nil
}

// dropOutputsOf deletes what a settled job wrote, on both sides: every abandoned
// attempt's output, and the kept attempt's history too — dead once the job has
// returned (its result is recorded and a replay never re-enters it), unless
// RetainHistory keeps it for inspection. The kept attempt's recordings stay until
// the caller discards them. Order matters:
// decline the stream, forget the copy, then delete source-first, or a running
// copy would put a deleted destination back. writers says which worker ran each
// attempt, so only that worker is asked to delete its stream.
func (c *Cluster) dropOutputsOf(job string, keep int, writers map[int]*workerConn) {
	client, err := c.sharedClient()
	if err != nil {
		return
	}
	ctx := context.WithoutCancel(c.ctx)
	// Every attempt's worker must be level on the job, or gone, first: deleting a
	// stream mid-transaction wedges that worker's whole pull, and a stream not yet
	// copied would be missed below and land on the coordinator for good.
	waited := map[*workerConn]bool{}
	for _, w := range writers {
		if w == nil || waited[w] || !c.pulls(w) {
			continue
		}
		waited[w] = true
		c.awaitPulled(w, job)
	}
	if c.ctx.Err() != nil {
		return
	}
	names, err := client.ListStreams(ctx)
	if err != nil {
		c.log.Warn("wings: could not look for abandoned output", "job", job, "err", err)
		return
	}
	var stale []outputName
	for _, name := range names {
		o, ok := parseOutput(name)
		if !ok || o.Job != streamPart(job) {
			continue
		}
		// The kept attempt's recordings stay; its history is dead once the job has
		// returned — no attempt will replay it — so it goes too, unless RetainHistory
		// keeps it so the inspector can still show the thread's execution.
		if o.Attempt == keep && (o.Prefix != historyPrefix || c.cfg.RetainHistory) {
			continue
		}
		stale = append(stale, o)
	}
	if len(stale) == 0 {
		return
	}
	staleNames := make([]string, len(stale))
	for i, o := range stale {
		staleNames[i] = o.String()
	}

	c.markDropped(staleNames)
	defer c.unmarkDropped(staleNames)

	fleet := c.fleet()
	reachable := func(w *workerConn) bool {
		return w != nil && w.client != client && slices.Contains(fleet, w)
	}
	for _, o := range stale {
		name := o.String()
		c.log.Debug("wings: dropping a settled job's output",
			"job", job, "stream", name, "attempt", o.Attempt, "keep", keep)
		if w := writers[o.Attempt]; reachable(w) {
			if c.outputs != nil {
				c.outputs.Forget(w.id, name)
			}
			if err := dropStream(ctx, w.client, name); err != nil && !w.gone() {
				c.log.Warn("wings: could not discard abandoned output on a worker",
					"worker", w.id, "stream", name, "err", err)
			}
		}
		// A recording was also copied as a prior onto every later attempt's worker.
		if o.Prefix == recordingPrefix {
			prior := o.in(priorPrefix).String()
			for attempt, w := range writers {
				if attempt <= o.Attempt || !reachable(w) {
					continue
				}
				if err := dropStream(ctx, w.client, prior); err != nil && !w.gone() {
					c.log.Warn("wings: could not discard a prior on a worker",
						"worker", w.id, "stream", prior, "err", err)
				}
			}
		}
		if err := dropStream(ctx, client, name); err != nil {
			c.log.Warn("wings: could not discard abandoned output", "stream", name, "err", err)
		}
	}
}

// fleet is a snapshot of the workers, for use without the lock.
func (c *Cluster) fleet() []*workerConn {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*workerConn(nil), c.workers...)
}

// markDropped records a stream as deleted so no discovery pass restarts its
// copy; wasDropped reports it, unmarkDropped clears it once the stream is gone.
func (c *Cluster) markDropped(names []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dropped == nil {
		c.dropped = map[string]bool{}
	}
	for _, n := range names {
		c.dropped[n] = true
	}
}

func (c *Cluster) unmarkDropped(names []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range names {
		delete(c.dropped, n)
	}
}

func (c *Cluster) wasDropped(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dropped[name]
}

// dropStreamRetries bounds how long dropStream waits out a broker still replaying
// the cluster catalog before it gives up and returns the error.
const dropStreamRetries = 6

// dropStream deletes a stream. Deleting one already gone is not an error. A
// clustered broker still catching up refuses the existence check
// (codes.Unavailable) rather than answer "gone" — answering gone would skip the
// delete and leave the stream's follower and log running on its holders — so wait
// that out and retry rather than treat the refusal as gone.
func dropStream(ctx context.Context, client *dsclient.Client, name string) error {
	for attempt := 0; ; attempt++ {
		ok, err := flow.StreamExists(ctx, client, name)
		if err != nil {
			if status.Code(err) == codes.Unavailable && attempt < dropStreamRetries &&
				sleepCtx(ctx, reconnectBackoff(attempt+1)) {
				continue
			}
			return fmt.Errorf("wings: check %s: %w", name, err)
		}
		if !ok {
			return nil
		}
		if err := client.DeleteStream(ctx, name); err != nil {
			return fmt.Errorf("wings: discard %s: %w", name, err)
		}
		return nil
	}
}
