package wings

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/ligustah/wings/flow"
)

// Packing empties the workers whose threads the others have room for, and the
// autoscaler retires each once it is empty: a node costs the same busy or idle,
// so fewer, fuller nodes cost less. Nothing more is placed on such a worker, and
// its threads leave one by one, each when moving it is cheap or costs less than
// waiting for it (worthRedoing). One that went idle
// on its own is left to the idle timeout.

// packAfter is how long a worker must have been emptiable before it is
// emptied, so a dip in the load does not move threads back and forth. A
// variable for tests.
var packAfter = 30 * time.Second

const (
	// packMaxBytes bounds the history emptying one worker may have replayed.
	packMaxBytes = 64 << 20
	// packMaxRedo bounds the work a running thread may lose: the time since its
	// history last grew or it last checkpointed, which a move has it do again.
	packMaxRedo = 15 * time.Second
	// packAskAgain is how long after asking for a thread back to ask again.
	packAskAgain = 10 * time.Second
)

// packAfterLocked is packAfter, or a boot if that takes longer: a worker
// retired and then launched again costs a boot. Call with mu held.
func (c *Cluster) packAfterLocked() time.Duration { return max(packAfter, c.bootTime) }

// packCost is what moving a job costs, and whether it is cheap enough to move:
// one that would redo more than packMaxRedo is not.
func (c *Cluster) packCost(p *pendingJob, now time.Time, settle time.Duration) (bytes int64, ok bool) {
	redo, ok := c.movable(p, now, settle)
	return p.stateBytes, ok && redo <= packMaxRedo
}

// movable reports whether a job can move at all, and the work the move would
// have it do again: for a running thread, the time since its history last grew
// or it last checkpointed. A thread parked on a channel in p2p cannot move: only
// its worker can wake it. Nor can one placed within settle, so a thread is not
// moved on and on.
func (c *Cluster) movable(p *pendingJob, now time.Time, settle time.Duration) (redo time.Duration, ok bool) {
	switch {
	case p.yield != nil || p.finished() || p.incomplete:
		return 0, false
	case !p.since.IsZero() && now.Sub(p.since) < settle:
		return 0, false
	case p.started.IsZero():
		return 0, true
	case p.blocked:
		return 0, !c.pinned(p)
	}
	last := p.started
	for _, t := range []time.Time{p.historyAt, p.checkpointAt} {
		if t.After(last) {
			last = t
		}
	}
	return now.Sub(last), true
}

// worthRedoing picks the running threads of a worker being emptied that cost
// less to move than to wait for. The worker is kept until its last thread
// finishes, its slots paid for all along; a moved thread instead redoes its
// work since it last checkpointed on a slot elsewhere. Threads are taken from
// the one due to finish last for as long as that saves slot time; one that
// cannot move keeps the worker regardless. While a thread has not reported
// enough to tell when it will finish, none is picked. Call with mu held.
func (c *Cluster) worthRedoing(w *workerConn, jobs []*pendingJob, now time.Time, settle time.Duration) []*pendingJob {
	type thread struct {
		p          *pendingJob
		left, redo time.Duration
	}
	var (
		threads []thread
		kept    time.Duration // until the threads that cannot move are done
	)
	for _, p := range jobs {
		redo, ok := c.movable(p, now, settle)
		if p.finished() || p.started.IsZero() || ok && p.blocked {
			continue // moved without redoing anything
		}
		var eta time.Time
		if p.report != nil {
			eta = p.pace.eta(*p.report)
		}
		if eta.IsZero() {
			return nil
		}
		left := max(0, eta.Sub(now))
		if !ok {
			kept = max(kept, left)
			continue
		}
		threads = append(threads, thread{p, left, redo * time.Duration(max(1, p.weight))})
	}
	slices.SortFunc(threads, func(a, b thread) int { return cmp.Compare(b.left, a.left) })
	slots := time.Duration(max(1, c.slotsOf(w)))
	var redone, best time.Duration
	picked := 0
	for i, t := range threads {
		redone += t.redo
		until := kept
		if i+1 < len(threads) {
			until = max(until, threads[i+1].left)
		}
		if saved := slots*(threads[0].left-until) - redone; saved > best {
			best, picked = saved, i+1
		}
	}
	out := make([]*pendingJob, picked)
	for i := range picked {
		out[i] = threads[i].p
	}
	return out
}

// pinned reports whether a job can wake only where it is: a thread parked on a
// channel in p2p. Call with mu held.
func (c *Cluster) pinned(p *pendingJob) bool {
	return c.p2p != nil && p.blocked && (p.wait == string(flow.WaitRecv) || p.wait == string(flow.WaitSend))
}

// packableLocked picks the workers to empty: as many as leave the rest room for
// all their threads, the costliest first, then those with the fewest. on is the
// jobs each worker has and unplaced the jobs with none, which have first call on
// the room. Call with mu held.
func (c *Cluster) packableLocked(live []*workerConn, on map[*workerConn][]*pendingJob, unplaced int) []*workerConn {
	type option struct {
		w     *workerConn
		bytes int64
	}
	var options []option
	room := -unplaced
	for _, w := range live {
		room += max(0, c.slotsOf(w)-w.load())
		if c.slotsOf(w) == 0 || len(on[w]) == 0 && !w.vacating || slices.ContainsFunc(on[w], c.pinned) {
			continue
		}
		var bytes int64
		for _, p := range on[w] {
			bytes += p.stateBytes
		}
		if bytes <= packMaxBytes {
			options = append(options, option{w, bytes})
		}
	}
	first := func(b bool) int {
		if b {
			return 0
		}
		return 1
	}
	// One picked before stays ahead of its equals, so the choice settles.
	slices.SortStableFunc(options, func(a, b option) int {
		return cmp.Or(cmp.Compare(first(a.w.vacating), first(b.w.vacating)), cmp.Compare(b.w.price(), a.w.price()),
			cmp.Compare(len(on[a.w]), len(on[b.w])),
			cmp.Compare(first(!a.w.packSince.IsZero()), first(!b.w.packSince.IsZero())), cmp.Compare(a.bytes, b.bytes))
	})
	var picked []*workerConn
	left := len(live) - max(1, c.cfg.Scaling.Min)
	for _, o := range options {
		if len(picked) == left {
			break
		}
		after := room - max(0, c.slotsOf(o.w)-o.w.load()) - o.w.load()
		if after < 0 {
			continue
		}
		room = after
		picked = append(picked, o.w)
	}
	return picked
}

// pack marks the workers packableLocked has picked for the settle time as being
// emptied, moves their unstarted jobs and asks for the started ones back as each
// becomes cheap to move. Only an autoscaled fleet above its floor is packed:
// elsewhere an emptied worker is never retired.
func (c *Cluster) pack(now time.Time) {
	if !c.cfg.Scaling.enabled() {
		return
	}
	type emptying struct {
		w      *workerConn
		queued []*pendingJob
		backs  []controlEnvelope
	}
	var work []emptying

	c.mu.Lock()
	var live []*workerConn
	for _, w := range c.workers {
		if w.available() {
			live = append(live, w)
		}
	}
	on := map[*workerConn][]*pendingJob{}
	unplaced := 0
	for _, p := range c.pending {
		switch {
		case p.worker != nil:
			on[p.worker] = append(on[p.worker], p)
		case p.wantsSlot():
			unplaced++
		}
	}
	settle := c.packAfterLocked()
	picked := c.packableLocked(live, on, unplaced)
	for _, w := range live {
		if !slices.Contains(picked, w) {
			w.packSince = time.Time{}
			if w.vacating {
				w.vacating = false
				c.noteWorkerLocked(w)
			}
			continue
		}
		if w.packSince.IsZero() {
			w.packSince = now
		}
		if !w.vacating {
			if now.Sub(w.packSince) < settle {
				continue
			}
			w.vacating = true
			c.noteWorkerLocked(w)
			c.log.Info("wings: emptying a worker the others have room for, so it can be retired",
				"worker", w.id, "jobs", len(on[w]))
		}
		e := emptying{w: w}
		redo := c.worthRedoing(w, on[w], now, settle)
		for _, p := range on[w] {
			switch _, ok := c.packCost(p, now, settle); {
			case !ok && !slices.Contains(redo, p):
			case p.started.IsZero():
				e.queued = append(e.queued, p)
			case now.Sub(p.askedBack) >= packAskAgain:
				p.askedBack = now
				e.backs = append(e.backs, controlEnvelope{Job: p.job.ID, Attempt: p.job.Attempt, HandBack: true})
			}
		}
		if len(e.queued)+len(e.backs) > 0 {
			work = append(work, e)
		}
	}
	c.mu.Unlock()

	for _, e := range work {
		c.log.Debug("wings: moving jobs off a worker being emptied", "worker", e.w.id, "queued", len(e.queued), "handed_back", len(e.backs))
		slices.SortFunc(e.queued, cheaperToMove)
		for _, p := range e.queued {
			c.move(p, fmt.Sprintf("packed: %s is being emptied", e.w.id), movePacked, false, false)
		}
		if len(e.backs) == 0 || e.w.control == nil || e.w.dead.Load() {
			continue
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(e.w.ctx), 10*time.Second)
		if _, err := e.w.control.Append(ctx, e.backs); err != nil {
			c.log.Debug("wings: could not ask a worker to hand back its jobs", "worker", e.w.id, "err", err)
		}
		cancel()
	}
}
