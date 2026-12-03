package wings

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ligustah/durable_streams/dsclient"
	"github.com/ligustah/wings/flow"
)

// recoveredJob is one job a previous coordinator left outstanding. One read from
// the job store is complete: it has its input and can be placed at once. One
// read from the journal (a coordinator from before the store) has no input; the
// workflow's replay brings it at the fork, which rejoins the job by origin, and
// until then it is waitable but not dispatchable.
type recoveredJob struct {
	job         jobEnvelope
	origin      flow.Origin
	worker      string         // where its current attempt was sent, or empty
	ran         map[int]string // where each attempt was sent
	mirrorFrom  map[int]int64  // by attempt, where its result can first appear on the mirror
	yield       *yieldEnvelope
	held        bool
	complete    bool
	placed      bool
	consumeBase uint64
	infraMoves  int
	// at is when its record was made, before it was sent; zero from the journal.
	at time.Time
}

// outstandingInStore is the jobs the job store holds open.
func (c *Cluster) outstandingInStore(ctx context.Context) ([]*recoveredJob, error) {
	recs, err := c.openJobs.latest(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]*recoveredJob, len(recs))
	for i, r := range recs {
		out[i] = &recoveredJob{
			job: r.Job, origin: r.Origin, worker: r.Worker, ran: r.Ran, mirrorFrom: r.MirrorFrom, yield: r.Yield,
			held: r.Worker == "" && r.Yield == nil, complete: true, placed: r.Placed,
			consumeBase: r.ConsumeBase, infraMoves: r.InfraMoves, at: r.At,
		}
		if out[i].ran == nil {
			out[i].ran = map[int]string{}
		}
	}
	return out, nil
}

// recoverJobs rebuilds the jobs previous coordinators left outstanding from the
// journal and attaches them to the workers still running them. Call before any
// worker is adopted, so an arriving result finds its job.
func (c *Cluster) recoverJobs(ctx context.Context, workers []*workerConn) error {
	read := c.outstandingInJournal
	if c.openJobs != nil && c.openJobs.inherited {
		read = c.outstandingInStore
	}
	left, err := read(ctx)
	if err != nil {
		return err
	}
	if len(left) == 0 {
		return nil
	}
	settled, err := c.mirroredResults(ctx, left)
	if err != nil {
		return err
	}
	byID := map[string]*workerConn{}
	for _, w := range workers {
		byID[w.id] = w
	}
	arrived, err := c.arrived(ctx, left, byID)
	if err != nil {
		return err
	}

	now := time.Now()
	var entries []journalEntry
	c.mu.Lock()
	for _, r := range left {
		p := &pendingJob{
			job:         r.job,
			done:        make(chan struct{}),
			bounds:      boundsOf(r.job.Func),
			origin:      r.origin,
			placed:      r.placed || !r.held || r.worker != "",
			yield:       r.yield,
			ran:         map[int]*workerConn{},
			mirrorFrom:  r.mirrorFrom,
			recovered:   true,
			incomplete:  !r.complete,
			consumeBase: r.consumeBase,
			infraMoves:  r.infraMoves,
		}
		for attempt, id := range r.ran {
			if w := byID[id]; w != nil {
				p.ran[attempt] = w
			}
		}
		where := "held: nothing to run it on"
		switch {
		case r.yield != nil:
			where = r.yield.describe()
		case r.worker != "" && byID[r.worker] != nil && !arrived[r.job.ID]:
			// Recorded as sent, but the predecessor died before the send: placed
			// again, and not at the cost of an attempt.
			p.infraMoves++
			where = "held: it never reached worker " + r.worker
		case r.worker != "":
			if w := byID[r.worker]; w != nil {
				p.worker = w
				p.since, p.started, p.beat = now, now, now
				c.charge(w, p)
				where = "still on worker " + w.id
			} else {
				where = "held: worker " + r.worker + " is gone"
			}
		}
		if res, ok := settled[p.job.ID]; ok {
			// Finished before the predecessor died; its result is on the mirror.
			if p.worker != nil {
				c.release(p.worker, p)
				p.worker = nil
			}
			p.yield = nil
			p.settle(res)
			where = "finished; its result is kept for the replay"
		}
		c.pending[p.job.ID] = p
		if key := p.origin.Key(); key != "" {
			c.byOrigin[key] = p
		}
		entries = append(entries, journalEntry{
			Kind: journalRecovered, Job: p.job.ID, Func: p.job.Func,
			Worker: workerID(p.worker), Attempt: p.job.Attempt, Err: where,
		}.from(p.origin))
	}
	// Nested depends on the parent being recovered, so it is set once all are.
	var lineages []*pendingJob
	for _, p := range c.pending {
		if p.recovered {
			p.job.Nested = c.parentJobLocked(p.origin) != nil
			if p.worker != nil {
				c.followHistory(p, p.job.Attempt)
			}
			if !p.incomplete && !p.finished() && len(p.job.Lineage) > 1 {
				lineages = append(lineages, p)
			}
		}
	}
	c.mu.Unlock()

	// A thread of run code is reached by replaying its ancestors to its fork. One
	// forked just before the predecessor died may have no fork on record yet; it
	// waits, as a journal-recovered job does, for the resumed run to fork it again.
	for _, p := range lineages {
		if c.forkRecorded(ctx, p.job) {
			continue
		}
		c.mu.Lock()
		p.incomplete = true
		c.mu.Unlock()
	}

	for _, e := range entries {
		c.journal.record(e)
	}
	c.log.Info("wings: recovered the jobs a previous coordinator left outstanding", "jobs", len(left))
	return nil
}

// outstandingInJournal reads the journal for jobs previous coordinators
// dispatched and never saw settle, in the order first seen.
func (c *Cluster) outstandingInJournal(ctx context.Context) ([]*recoveredJob, error) {
	client, err := c.sharedClient()
	if err != nil {
		return nil, err
	}
	s, err := client.OpenStream[journalEntry](journalStream)
	if err != nil {
		return nil, fmt.Errorf("wings: open %s: %w", journalStream, err)
	}
	jobs := map[string]*recoveredJob{}
	var order []string
	for from := int64(0); ; {
		recs, err := patiently(ctx, unavailable, func() ([]dsclient.OffsetRecord[journalEntry], error) { return s.Read(ctx, from, 512) })
		if err != nil {
			return nil, fmt.Errorf("wings: read %s at %d: %w", journalStream, from, err)
		}
		if len(recs) == 0 {
			break
		}
		for _, rec := range recs {
			from = rec.Offset + 1
			e := rec.Record
			if e.Job == "" || e.Epoch == c.epoch {
				continue
			}
			r := jobs[e.Job]
			if r == nil {
				r = &recoveredJob{ran: map[int]string{}}
				r.job.ID = e.Job
				r.origin = flow.Origin{Run: e.Run, Thread: e.Thread, Step: e.Step}
				r.job.Run, r.job.Thread = e.Run, e.Thread
				jobs[e.Job] = r
				order = append(order, e.Job)
			}
			if e.Func != "" {
				r.job.Func = e.Func
			}
			switch e.Kind {
			case journalSubmitted, journalRedispatch, journalRecovered:
				r.job.Attempt = e.Attempt
				r.worker, r.held, r.yield = e.Worker, e.Worker == "", nil
				if e.Worker != "" {
					r.ran[e.Attempt] = e.Worker
				}
			case journalHeld:
				r.job.Attempt = e.Attempt
				r.worker, r.held, r.yield = "", true, nil
			case journalYielded:
				r.job.Attempt = e.Attempt
				r.worker, r.held, r.yield = "", false, e.Yield
			case journalCompleted, journalFailed:
				delete(jobs, e.Job)
			}
		}
	}
	var out []*recoveredJob
	for _, id := range order {
		// A job has a function, or a thread (run-code reached by lineage); an
		// entry with neither is not one the journal can describe.
		if r, ok := jobs[id]; ok && (r.job.Func != "" || r.job.Thread != "") {
			out = append(out, r)
		}
	}
	return out, nil
}

// mirroredResults reads the settled results a previous coordinator saw of the
// jobs left, by job. A settled result means the job is over. In the default mode
// these come from the store-and-forward mirror, read on each worker the jobs ran
// on from where their results can first appear; in p2p mode there is no mirror,
// so they are read from the workers' own result streams, which the cluster
// replicated and kept.
func (c *Cluster) mirroredResults(ctx context.Context, left []*recoveredJob) (map[string]resultEnvelope, error) {
	client, err := c.sharedClient()
	if err != nil {
		return nil, err
	}
	want := make(map[string]bool, len(left))
	for _, r := range left {
		want[r.job.ID] = true
	}
	if c.cfg.P2P != nil {
		return c.settledResults(ctx, client, want)
	}
	// A recorded position is where the attempt's result can first land; an
	// attempt without one, from an older record, may have it anywhere.
	start := map[string]int64{}
	note := func(worker string, from int64, known bool) {
		if worker == "" {
			return
		}
		if !known {
			from = 0
		}
		if cur, ok := start[worker]; !ok || from < cur {
			start[worker] = from
		}
	}
	for _, r := range left {
		for attempt, worker := range r.ran {
			from, ok := r.mirrorFrom[attempt]
			note(worker, from, ok)
		}
		from, ok := r.mirrorFrom[r.job.Attempt]
		note(r.worker, from, ok)
	}
	out := map[string]resultEnvelope{}
	for worker, start := range start {
		name := mirrorStreamFor(worker)
		ok, err := flow.StreamExists(ctx, client, name)
		if err != nil {
			return nil, fmt.Errorf("wings: check %s: %w", name, err)
		}
		if !ok {
			continue
		}
		s, err := client.OpenStream[mirroredResult](name)
		if err != nil {
			return nil, fmt.Errorf("wings: open %s: %w", name, err)
		}
		for from := start; ; {
			recs, err := patiently(ctx, unavailable, func() ([]dsclient.OffsetRecord[mirroredResult], error) { return s.Read(ctx, from, 512) })
			if err != nil {
				return nil, fmt.Errorf("wings: read %s at %d: %w", name, from, err)
			}
			if len(recs) == 0 {
				break
			}
			for _, rec := range recs {
				from = rec.Offset + 1
				if want[rec.Record.Result.ID] && rec.Record.Result.Yield == nil {
					out[rec.Record.Result.ID] = rec.Record.Result
				}
			}
		}
	}
	return out, nil
}

// clusterStreamNames lists every live stream cluster-wide. In p2p mode a stream
// can live entirely off the coordinator — the placement split keeps the workers'
// expendable streams off it — so its local catalog is not the whole picture; the
// names come from the raft registry every node agrees on. Off p2p the
// coordinator holds them all, so the client's own listing is enough.
func (c *Cluster) clusterStreamNames(ctx context.Context, client *dsclient.Client) ([]string, error) {
	if c.p2p != nil && c.p2p.node != nil {
		recs := c.p2p.node.Registry().Streams()
		names := make([]string, len(recs))
		for i, r := range recs {
			names[i] = r.GetName()
		}
		return names, nil
	}
	return client.ListStreams(ctx)
}

// settledResults is mirroredResults for p2p mode: it reads the workers' result
// streams directly, since the cluster already holds them replicated. A yield is
// not a settlement, so it is skipped as it is on the mirror.
func (c *Cluster) settledResults(ctx context.Context, client *dsclient.Client, want map[string]bool) (map[string]resultEnvelope, error) {
	names, err := c.clusterStreamNames(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("wings: list streams: %w", err)
	}
	out := map[string]resultEnvelope{}
	for _, name := range names {
		if !strings.HasPrefix(name, resultStreamPrefix) {
			continue
		}
		s, err := client.OpenStream[resultEnvelope](name)
		if err != nil {
			return nil, fmt.Errorf("wings: open %s: %w", name, err)
		}
		for from := int64(0); ; {
			recs, err := patiently(ctx, unavailable, func() ([]dsclient.OffsetRecord[resultEnvelope], error) { return s.Read(ctx, from, 512) })
			if err != nil {
				return nil, fmt.Errorf("wings: read %s at %d: %w", name, from, err)
			}
			if len(recs) == 0 {
				break
			}
			for _, rec := range recs {
				from = rec.Offset + 1
				if want[rec.Record.ID] && rec.Record.Yield == nil {
					out[rec.Record.ID] = rec.Record
				}
			}
		}
	}
	return out, nil
}

// complete gives a recovered job the envelope the replay forked it with, and
// reports whether it now needs placing. Call with mu held.
func (p *pendingJob) complete(job jobEnvelope) (place bool) {
	if !p.incomplete {
		return false
	}
	p.job.Func, p.job.Payload, p.job.Nested = job.Func, job.Payload, job.Nested
	p.job.Root, p.job.Lineage = job.Root, job.Lineage
	p.incomplete = false
	return p.worker == nil && p.yield == nil && !p.finished()
}

// forkRecorded reports whether every ancestor on a job's lineage has the fork of
// the next one on record, so the job can be reached by replaying them.
func (c *Cluster) forkRecorded(ctx context.Context, job jobEnvelope) bool {
	run := runOf(job)
	for i := 0; i+1 < len(job.Lineage); i++ {
		evs, err := c.threadHistory(ctx, run, job.Lineage[i])
		if err != nil {
			c.log.Warn("wings: could not read a recovered thread's ancestor; waiting for it to be forked again",
				"job", job.ID, "ancestor", job.Lineage[i], "err", err)
			return false
		}
		if !forkReaches(evs, job.Lineage[i+1]) {
			return false
		}
	}
	return true
}

// sendClockSlack is how far a worker's broker clock may run behind the
// coordinator's when a job stream is read back for what was sent.
const sendClockSlack = time.Minute

// arrived reports which recovered jobs on a live worker are in that worker's
// job stream at their current attempt. Those without a send time (from the
// journal, which records a send only once made) count as arrived. Each worker's
// stream is read back from its end, only as far as the oldest send in question.
func (c *Cluster) arrived(ctx context.Context, left []*recoveredJob, byID map[string]*workerConn) (map[string]bool, error) {
	out := map[string]bool{}
	type sent struct {
		attempt int
		at      time.Time
	}
	on := map[*workerConn]map[string]sent{}
	for _, r := range left {
		w := byID[r.worker]
		if r.worker == "" || w == nil {
			continue
		}
		if r.at.IsZero() || w.jobs == nil {
			out[r.job.ID] = true
			continue
		}
		if on[w] == nil {
			on[w] = map[string]sent{}
		}
		on[w][r.job.ID] = sent{r.job.Attempt, r.at}
	}
	for w, want := range on {
		var oldest time.Time
		for _, s := range want {
			if oldest.IsZero() || s.at.Before(oldest) {
				oldest = s.at
			}
		}
		cutoff := oldest.Add(-sendClockSlack).UnixNano()
		info, err := patiently(ctx, unavailable, func() (dsclient.StreamInfo, error) { return w.jobs.Info(ctx) })
		if err != nil {
			return nil, fmt.Errorf("wings: read the jobs sent to worker %s: %w", w.id, err)
		}
		// Only a read reaching back past the sends, or to the stream's very start,
		// can say a job never arrived; one cut short by retention assumes it did.
		covered := info.Oldest <= 0
		for end := info.Newest; end >= info.Oldest && len(want) > 0; end -= recordBatch {
			from := max(info.Oldest, end-recordBatch+1)
			recs, err := patiently(ctx, unavailable, func() ([]dsclient.OffsetRecord[jobEnvelope], error) {
				return w.jobs.Read(ctx, from, int(end-from+1))
			})
			if err != nil {
				return nil, fmt.Errorf("wings: read the jobs sent to worker %s: %w", w.id, err)
			}
			older := false
			for _, rec := range recs {
				if s, ok := want[rec.Record.ID]; ok && s.attempt == rec.Record.Attempt {
					out[rec.Record.ID] = true
					delete(want, rec.Record.ID)
				}
				older = older || rec.Timestamp < cutoff
			}
			if older || len(recs) == 0 {
				covered = covered || older
				break
			}
		}
		if !covered {
			for id := range want {
				out[id] = true
			}
		}
	}
	return out, nil
}
