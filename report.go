package wings

import (
	"context"
	"sync"
)

// attemptReports is what each attempt on a worker has last told the coordinator
// about itself, kept so a coordinator that takes over can be told again.
type attemptReports struct {
	mu sync.Mutex
	// by attempt key; an attempt is in it from its first Started beat until its
	// job leaves the worker.
	by map[string]*beatEnvelope
}

// note folds one beat the worker sent into its attempt's report.
func (r *attemptReports) note(b beatEnvelope) {
	if b.Job == "" || b.Lost != "" {
		return
	}
	key := attemptKey(b.Job, b.Attempt)
	r.mu.Lock()
	defer r.mu.Unlock()
	cur := r.by[key]
	if cur == nil {
		if !b.Started {
			return
		}
		if r.by == nil {
			r.by = map[string]*beatEnvelope{}
		}
		cur = &beatEnvelope{Job: b.Job, Attempt: b.Attempt}
		r.by[key] = cur
	}
	if len(b.Checkpoint) > 0 {
		cur.Checkpoint = b.Checkpoint
	}
	if b.Report != nil {
		cur.Report = b.Report
	}
	if b.Woke {
		cur.Wait, cur.Evicted, cur.Channel = "", false, ""
	}
	if b.Wait != "" {
		cur.Wait = b.Wait
	}
	if b.Evicted {
		cur.Evicted, cur.Channel = true, b.Channel
	}
}

func (r *attemptReports) forget(job string, attempt int) {
	r.mu.Lock()
	delete(r.by, attemptKey(job, attempt))
	r.mu.Unlock()
}

// report beats once for every attempt here that has started, saying where it
// is, for a coordinator that has just taken this worker over. Sent under the
// lock every beat is noted under, so no transition noted after it is overtaken.
func (n *workerNode) report(ctx context.Context) {
	n.reports.mu.Lock()
	defer n.reports.mu.Unlock()
	beats := make([]beatEnvelope, 0, len(n.reports.by))
	for _, b := range n.reports.by {
		beats = append(beats, *b)
	}
	if len(beats) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stateAppend)
	defer cancel()
	if _, err := n.beats.Append(ctx, beats); err != nil {
		n.log.Warn("wings: could not tell a new coordinator where this worker's jobs are", "err", err)
	}
}

// askReport has a worker this coordinator took over say where each attempt it
// holds is — blocked, evicted, its checkpoint — which a predecessor learned
// from beats this one never read.
func (c *Cluster) askReport(w *workerConn) {
	if w.control == nil || w.dead.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(w.ctx), stateAppend)
	defer cancel()
	if _, err := w.control.Append(ctx, []controlEnvelope{{Report: true}}); err != nil {
		c.log.Warn("wings: could not ask a worker taken over where its jobs are", "worker", w.id, "err", err)
	}
}
