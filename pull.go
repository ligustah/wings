package wings

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"

	"github.com/ligustah/commitlog/compress"
	streams "github.com/ligustah/durable_streams"
	"github.com/ligustah/durable_streams/broker/client/dsremote"
	"github.com/ligustah/durable_streams/dsclient"
	"github.com/ligustah/durable_streams/dswire"
	"github.com/ligustah/wings/flow"
)

// The coordinator copies what an attempt commits (its history, recordings, byte
// streams) transaction by transaction, applied whole and in commit order, so a
// retry is never handed a history ahead of the recording it names. The engine
// does this: a worker's broker publishes finished transactions, the coordinator
// pulls them per worker under a durable cursor, exactly once. A shared channel's
// outbox is the exception — written outside a transaction, it comes by the
// stream mirror (output.go).

// pullSource keys a worker's subscription cursor; the worker id is stable across
// a coordinator restart.
func pullSource(workerID string) string { return "wings.worker." + workerID }

// pull keeps the coordinator's copy of what one worker's attempts commit, until
// the worker is gone. In-process workers share the engine and have nothing to copy.
//
// dest.Pull blocks until it errs or the context ends; a broker that wedges on a
// transaction it can neither finish nor abandon leaves it blocked without ever
// returning to be retried. So it runs on its own goroutine and this one watches
// the coordinator's progress against the worker's committed offsets: a pull that
// stays behind while applying nothing is reconnected, and if that does not clear
// it, the worker is treated as lost so its jobs move rather than the run hanging.
func (c *Cluster) pull(w *workerConn) {
	if !c.pulls(w) {
		return
	}
	dest := c.engine.Coordinator()
	via := c.pullConn(w)
	if via != w.remote {
		defer via.Close()
	}
	t := time.NewTicker(pullWatchInterval)
	defer t.Stop()

	var (
		watch   pullWatch
		excused bool // the last reading's stall was put down to the coordinator
	)
	for w.ctx.Err() == nil && !w.dead.Load() {
		pullCtx, cancel := context.WithCancel(w.ctx)
		done := make(chan error, 1)
		go func() {
			done <- dest.Pull(pullCtx, streams.PullOptions{
				Source:   pullSource(w.id),
				Producer: "wings.pull." + w.id,
				Open: func(ctx context.Context, from int64) (streams.TransactionSource, error) {
					if pullHold != nil {
						if err := pullHold(ctx, w.id); err != nil {
							return nil, err
						}
					}
					// Resolved each open: the connection is the cluster's to replace.
					broker := via.Conn()
					if broker == nil {
						var err error
						if broker, err = via.Cluster().Any(); err != nil {
							return nil, err
						}
					}
					return broker.SubscribeTransactions(ctx, "wings.coordinator", from)
				},
				// One incarnation per writer: a moved job is a new attempt under a
				// new id, so no writer is superseded under the same name.
				Epoch: func(string) (uint16, error) { return 1, nil },
				Only:  c.pullWanted,
				Stream: func(log string) (string, bool) {
					name, ok := c.pulledStream(log)
					if o, isOut := parseOutput(name); ok && isOut && o.Prefix == chanvalPrefix {
						c.subscribeConsumes(w.id, o.Name)
					}
					return name, ok
				},
				Options: c.pulledOptions,
			})
		}()

		var (
			err         error
			interrupted bool
		)
	watching:
		for {
			select {
			case err = <-done:
				cancel()
				break watching
			case <-w.ctx.Done():
				cancel()
				<-done
				return
			case now := <-t.C:
				ours, behind, localWait, perr := c.pullStatus(w.ctx, w, "")
				if perr != nil {
					continue // a reading we could not take is not a stall
				}
				// The pull applies into the same store, so while that store is slow to
				// answer, a frozen pull is the coordinator's stall and not the worker's:
				// moving its jobs would only pile more onto the coordinator.
				localSlow := localWait >= pullLocalStall
				if localSlow && behind && !excused {
					c.log.Warn("wings: the coordinator's own store is slow to answer; not holding a stalled pull against the worker",
						"worker", w.id, "waited", localWait.Round(time.Millisecond))
				}
				excused = localSlow && behind
				reconnect, lost := watch.observe(behind && !localSlow, ours, w.pulled.received.Load(), now)
				if lost {
					c.log.Error("wings: coordinator's pull of a worker is wedged; treating the worker as lost",
						append([]any{"worker", w.id, "stalled_for", pullFaultGrace}, c.stuckPull(w)...)...)
					cancel()
					<-done
					c.journal.record(journalEntry{Kind: journalWorkerGone, Worker: w.id, Err: "pull wedged"})
					w.dead.Store(true)
					c.redispatchFrom(w, true)
					return
				}
				if reconnect {
					c.log.Warn("wings: coordinator's pull of a worker has made no progress; reconnecting",
						append([]any{"worker", w.id, "stalled_for", pullInterruptGrace}, c.stuckPull(w)...)...)
					// Taken before the pull is cut: its stacks show what it is stuck on.
					if c.kept.dumpStall(c.log, fmt.Sprintf("the pull of worker %s has made no progress for %s", w.id, pullInterruptGrace)) {
						c.wg.Go(func() { c.dumpWorkerStall(w) })
					}
					interrupted = true
					cancel()
					err = <-done
					break watching
				}
			}
		}

		if w.ctx.Err() != nil {
			return
		}
		if interrupted {
			continue // reopen at once; the stall clock keeps running across it
		}
		// A transaction that cannot be copied whole would leave an undetectable hole,
		// and a record too large for a message fails the same way on every retry, so
		// nothing more comes home from this worker: its jobs must move.
		incomplete := errors.Is(err, streams.ErrIncompleteTransaction)
		if incomplete || errors.Is(err, dsclient.ErrMessageTooLarge) {
			why := "a transaction cannot be copied whole"
			if !incomplete {
				why = fmt.Sprintf("a record is larger than the %d MiB a message may carry", maxMessage>>20)
			}
			c.log.Error("wings: cannot keep a worker's transactions; "+why+"; treating the worker as lost",
				"worker", w.id, "err", err)
			c.journal.record(journalEntry{Kind: journalWorkerGone, Worker: w.id, Err: "pull failed"})
			w.dead.Store(true)
			c.redispatchFrom(w, true)
			return
		}
		c.log.Debug("wings: stopped keeping a worker's transactions; resuming", "worker", w.id, "err", err)
		select {
		case <-w.ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// pullHold, when set, holds each pull of a worker from opening until it
// returns. For tests.
var pullHold func(ctx context.Context, worker string) error

// pulls reports whether what a worker's attempts commit comes home by the pull.
// In-process and p2p workers write where the coordinator reads.
func (c *Cluster) pulls(w *workerConn) bool { return w.remote != nil && c.engine != nil }

// awaitPulled waits until the coordinator holds everything a job wrote on its
// worker, and reports false if the worker is gone first. A finished job's result
// comes straight from the worker, its sends by the pull: settled before they are
// home, it would never be run again if the worker then died, and they would be
// lost with it. Level on the job's history is level on its sends, which commit
// in the same transactions.
func (c *Cluster) awaitPulled(w *workerConn, job string) bool {
	wait := outputPoll
	for {
		if level, err := c.pulledLevel(w.ctx, w, job); err == nil && level {
			return true
		}
		if !sleepCtx(w.ctx, wait) || w.dead.Load() {
			return false
		}
		wait = min(2*wait, time.Second)
	}
}

// pullMeter counts the bytes a worker's transaction subscription has delivered,
// as a gRPC stats handler on the coordinator's connection to that worker. A
// transaction can take longer than the watch's graces to arrive over a slow
// link, and reconnecting it then starts it over.
type pullMeter struct {
	received atomic.Int64
	total    *atomic.Int64 // the cluster's, across every worker
}

type pullRPC struct{}

func (m *pullMeter) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	if strings.HasSuffix(info.FullMethodName, "/SubscribeTransactions") {
		return context.WithValue(ctx, pullRPC{}, true)
	}
	return ctx
}

func (m *pullMeter) HandleRPC(ctx context.Context, s stats.RPCStats) {
	if in, ok := s.(*stats.InPayload); ok && ctx.Value(pullRPC{}) != nil {
		m.received.Add(int64(in.WireLength))
		m.total.Add(int64(in.WireLength))
	}
}

func (*pullMeter) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }

func (*pullMeter) HandleConn(context.Context, stats.ConnStats) {}

// newPullMeter is a meter for one worker's connection, counting into the
// cluster's total too.
func (c *Cluster) newPullMeter() *pullMeter { return &pullMeter{total: &c.pulledBytes} }

// pullWatch tracks whether the coordinator's pull of a worker is making
// progress. It escalates only while the coordinator is behind the worker's own
// committed offsets and neither the total it has applied nor the bytes it has
// received are climbing: a pull that is merely slow still advances, resetting
// the clock, so paging or a slow link never trips it.
type pullWatch struct {
	applied     int64     // the total committed offset last seen on the coordinator
	received    int64     // the bytes the subscription had delivered at that reading
	stalledFrom time.Time // when the current behind-and-frozen stretch began; zero if none
	reconnected bool      // a reconnect has already been asked for this stretch
}

// observe folds one progress reading into the watch and says what to do:
// reconnect the pull once it has been frozen while behind for pullInterruptGrace,
// then declare the worker lost if it stays frozen through pullFaultGrace.
func (pw *pullWatch) observe(behind bool, applied, received int64, now time.Time) (reconnect, lost bool) {
	if !behind || applied > pw.applied || received > pw.received {
		pw.applied = applied
		pw.received = received
		pw.stalledFrom = time.Time{}
		pw.reconnected = false
		return false, false
	}
	if pw.stalledFrom.IsZero() {
		pw.stalledFrom = now
		return false, false
	}
	stalled := now.Sub(pw.stalledFrom)
	switch {
	case stalled >= pullFaultGrace:
		return false, true
	case stalled >= pullInterruptGrace && !pw.reconnected:
		pw.reconnected = true
		return true, false
	}
	return false, false
}

// pullWanted declines only a push: the coordinator's own canonical stream copied
// out to a reader, which pulled home would land on that stream again and be
// pushed again. Every attempt is wanted, a moved-away one too: it may still
// finish first and be kept (deliver), and what it wrote counts toward whether
// the coordinator is level with its worker (pullStatus).
func (c *Cluster) pullWanted(workload string) bool {
	return !strings.HasPrefix(workload, pushPrefix)
}

// pulledStream says where a pulled record goes on the coordinator: the same name
// for a job's output, a shared-channel outbox among it; nowhere for plumbing, a
// prior (put there by the coordinator), or a stream the job has finished with. An
// outbox is pulled like any other output now that a send writes it inside the
// attempt's transaction, so the record and the history that justified it come
// home together.
func (c *Cluster) pulledStream(sourceLog string) (string, bool) {
	name, _, ok := streams.SplitPartitionLogName(sourceLog)
	if !ok {
		name = sourceLog
	}
	// A thread's log is pulled home under its own name, but is not a parseOutput
	// stream, so a settled job's history drop leaves it (see dropOutputsOf) and the
	// lines outlive the history.
	if strings.HasPrefix(name, logPrefix) {
		if c.wasDropped(name) {
			return "", false
		}
		return name, true
	}
	o, ok := parseOutput(name)
	if !ok {
		return "", false
	}
	switch {
	case o.Prefix == priorPrefix:
		return "", false
	case c.wasDropped(name):
		return "", false
	}
	return name, true
}

// pulledOptions opens every pulled destination with the cluster's storage
// settings, so the coordinator's copy — an attempt's history among the largest
// streams — is stored like every stream wings creates itself: the v3 block
// layout, and the cluster's codec when compression is on. The puller is the sole
// creator of these copies and every wings creator uses the same settings, so
// stating them here settles the stream's storage with nothing to disagree over.
func (c *Cluster) pulledOptions(string) []streams.StreamOption {
	opts := []streams.StreamOption{streams.WithBlockFormat(streamBlockFormat)}
	if streamCompression != dswire.CompressionNone {
		opts = append(opts, streams.WithCompression(compress.Codec(streamCompression)))
	}
	return opts
}

// pulledLevel reports whether the coordinator's copies of a job's outputs (or
// every job's, when job is empty) are as complete as the worker's own.
func (c *Cluster) pulledLevel(ctx context.Context, w *workerConn, job string) (bool, error) {
	_, behind, _, err := c.pullStatus(ctx, w, job)
	if err != nil {
		return false, err
	}
	return !behind, nil
}

// pullStatus reports the coordinator's copy of a job's outputs (every job's,
// when job is empty) against the worker's own: behind is true when any copy is
// short of the worker, and applied is the total committed offset the coordinator
// holds — a figure that only climbs as the pull applies more, so a frozen one
// while behind is a wedged pull rather than a slow one.
// localWait is the longest the coordinator's own store took to answer one read.
func (c *Cluster) pullStatus(ctx context.Context, w *workerConn, job string) (applied int64, behind bool, localWait time.Duration, err error) {
	client, err := c.sharedClient()
	if err != nil {
		return 0, false, 0, err
	}
	names, err := w.client.ListStreams(ctx)
	if err != nil {
		return 0, false, 0, err
	}
	// Fires while a read is still unanswered: the stacks then show what the store
	// is stuck on, which they no longer do once it answers.
	stall := time.AfterFunc(pullLocalStall, func() {
		c.kept.dumpStall(c.log, fmt.Sprintf("the coordinator's own store has not answered a read in %s", pullLocalStall))
	})
	stall.Stop()
	defer stall.Stop()
	for _, name := range names {
		o, ok := parseOutput(name)
		if !ok || o.Prefix == priorPrefix || (job != "" && o.Job != streamPart(job)) || c.neverPulled(w, name, o) {
			continue
		}
		theirs, err := committedThrough(ctx, w.client, name)
		if err != nil {
			return 0, false, 0, err
		}
		if theirs < 0 {
			continue
		}
		asked := time.Now()
		stall.Reset(pullLocalStall)
		ours, err := committedThrough(ctx, client, name)
		stall.Stop()
		localWait = max(localWait, time.Since(asked))
		if err != nil {
			return 0, false, 0, err
		}
		if ours > 0 {
			applied += ours
		}
		if ours < theirs {
			behind = true
		}
	}
	return applied, behind, localWait, nil
}

// stuckPull names which of a worker's output streams the coordinator is behind
// on, for a pull the watch judged stuck, as log attributes: how many, and the
// first. Each is logged at Debug with both offsets.
func (c *Cluster) stuckPull(w *workerConn) []any {
	client, err := c.sharedClient()
	if err != nil {
		return nil
	}
	names, err := w.client.ListStreams(w.ctx)
	if err != nil {
		return nil
	}
	var behind []string
	for _, name := range names {
		if o, ok := parseOutput(name); !ok || o.Prefix == priorPrefix || c.neverPulled(w, name, o) {
			continue
		}
		theirs, terr := committedThrough(w.ctx, w.client, name)
		ours, oerr := committedThrough(w.ctx, client, name)
		if terr != nil || oerr != nil || ours >= theirs {
			continue
		}
		behind = append(behind, name)
		c.log.Debug("wings: coordinator is behind a worker on a stream",
			"worker", w.id, "stream", name, "worker_committed", theirs,
			"coordinator_committed", ours, "wings_dropped", c.wasDropped(name))
	}
	if len(behind) == 0 {
		return nil
	}
	return []any{"streams_behind", len(behind), "first_behind", behind[0]}
}

// neverPulled reports a worker stream the pull will never bring level, so its
// offsets are no measure of the pull's progress: a retired channel's (the pull
// declines a dropped name), or a channel's value stream pushed to the worker as
// a reader or its consume stream pushed to the worker as the writer (the pull
// declines a push).
func (c *Cluster) neverPulled(w *workerConn, name string, o outputName) bool {
	return c.wasDropped(name) ||
		(o.Prefix == chanvalPrefix && c.pushedTo(w, o.Name)) ||
		(o.Prefix == chanconsPrefix && c.consumesPushedTo(w, o.Name)) ||
		(o.Prefix == blobPrefix && c.pushedBlobTo(w, o.Name))
}

// committedThrough is the offset of a stream's last committed record, or -1 when
// it is empty or absent.
func committedThrough(ctx context.Context, client *dsclient.Client, name string) (int64, error) {
	ok, err := flow.StreamExists(ctx, client, name)
	if err != nil || !ok {
		return -1, err
	}
	st, err := client.OpenStream[[]byte](name, dsclient.WithCodec[[]byte](dswire.RawCodec{}))
	if err != nil {
		return -1, err
	}
	info, err := st.Info(ctx)
	if err != nil {
		return -1, err
	}
	return info.NewestCommitted, nil
}

// dumpWorkerStall has a remote worker write its goroutines and keeps them
// beside the coordinator's: a stalled pull may be stuck on either side.
func (c *Cluster) dumpWorkerStall(w *workerConn) {
	r, ok := w.machine.(Runner)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancel()
	out, err := r.Run(ctx, fmt.Sprintf("pkill -USR1 -f %s; sleep 2; cat %s",
		shellQuote(path.Join(remoteWorkDir, "worker")), shellQuote(path.Join("/tmp", workerDumpName))))
	if err != nil {
		c.log.Warn("wings: could not read a stalled worker's goroutines", "worker", w.id, "err", err)
		return
	}
	c.kept.keepWorkerDump(c.log, w.id, out)
}

// pullConn is a connection to w's broker for its pull alone. Sharing one with
// the channel pushes and reads would share HTTP/2's connection window, and a
// few slow multi-megabyte responses on it can hold back every frame of the pull.
// Falls back to the worker's shared connection if a dial fails.
func (c *Cluster) pullConn(w *workerConn) *dsremote.Client {
	if w.addr == "" {
		return w.remote
	}
	conn, err := dialWorker(w.addr, grpc.WithStatsHandler(w.pulled))
	if err != nil {
		c.log.Warn("wings: pulling over the worker's shared connection", "worker", w.id, "err", err)
		return w.remote
	}
	return conn
}
