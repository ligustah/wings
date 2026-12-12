package wings

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"
)

// rebalance moves jobs waiting unstarted on one worker's queue to a worker with
// less to do, so a worker that joined after submit is not left idle. Runs on the
// watchdog; a moved job does not count against its attempts.
func (c *Cluster) rebalance(now time.Time) {
	c.mu.Lock()
	moves := c.rebalanceMovesLocked(now)
	c.mu.Unlock()

	if len(moves) == 0 {
		return
	}
	c.log.Debug("wings: moving queued jobs to workers with less to do", "jobs", len(moves),
		"from", moves[0].from.id, "to", moves[0].to.id)
	for _, m := range moves {
		c.move(m.p, fmt.Sprintf("rebalanced: queued on %s while %s had less to do", m.from.id, m.to.id), moveRebalanced, false, false)
	}
}

// rebalanceMove is one queued job to move from one worker to another.
type rebalanceMove struct {
	p        *pendingJob
	from, to *workerConn
}

// rebalanceMovesLocked plans the moves rebalance makes. Call with mu held.
func (c *Cluster) rebalanceMovesLocked(now time.Time) []rebalanceMove {
	var moves []rebalanceMove
	// Movable: jobs unstarted for at least a tick, cheapest first; moving the
	// head of a queue races the worker for it.
	queued := map[*workerConn][]*pendingJob{}
	for _, p := range c.pending {
		if p.worker == nil || !p.started.IsZero() || now.Sub(p.since) < rebalanceAfter {
			continue
		}
		queued[p.worker] = append(queued[p.worker], p)
	}
	for w, q := range queued {
		slices.SortFunc(q, cheaperToMove)
		// Only what is past the worker's slots waits for one; the rest is about to
		// start, its start not yet reported, and moving it races the worker.
		if slots := c.slotsOf(w); slots > 0 {
			waiting := max(0, w.load()-slots)
			queued[w] = q[:min(len(q), waiting)]
		}
	}

	// Greedy on a copy of the loads: fullest movable worker to emptiest, while
	// the two are more than a job apart.
	load := map[*workerConn]int{}
	for _, w := range c.workers {
		if w.available() && !w.vacating {
			load[w] = w.inflight
		}
	}
	for len(moves) < rebalanceStep {
		var from, to *workerConn
		for _, w := range c.workers {
			n, ok := load[w]
			if !ok {
				continue
			}
			if len(queued[w]) > 0 && (from == nil || n > load[from]) {
				from = w
			}
			if to == nil || n < load[to] {
				to = w
			}
		}
		if from == nil || to == nil || from == to || load[from]-load[to] < 2 {
			break
		}
		p := queued[from][0]
		queued[from] = queued[from][1:]
		load[from]--
		load[to]++
		moves = append(moves, rebalanceMove{p: p, from: from, to: to})
	}
	return moves
}

// cheaperToMove orders queued jobs for moving: least history to replay first,
// then deepest in the queue.
func cheaperToMove(a, b *pendingJob) int {
	return cmp.Or(cmp.Compare(a.stateBytes, b.stateBytes), b.since.Compare(a.since))
}

// shedCooldown is how long a worker asked to hand attempts back is not asked
// again, so the ones it hands back have landed before its load is read anew.
const shedCooldown = 5 * time.Second

// shedOverfull asks each worker with more ready attempts than slots to hand the
// extra back, as many as the other workers have slots free. Packing counts a
// waiting thread as holding no slot, so threads that wake together can find their
// worker full; started, they are not rebalance's to move. Its unstarted queue is
// left to rebalance.
func (c *Cluster) shedOverfull(now time.Time) {
	type ask struct {
		w      *workerConn
		n      int
		prefer []string
	}
	var asks []ask

	c.mu.Lock()
	unstarted := map[*workerConn]int{}
	started := map[*workerConn][]*pendingJob{}
	for _, p := range c.pending {
		switch {
		case p.worker == nil:
		case p.started.IsZero():
			unstarted[p.worker]++
		default:
			started[p.worker] = append(started[p.worker], p)
		}
	}
	room := 0
	for _, w := range c.workers {
		if w.available() && !w.vacating {
			room += max(0, max(1, c.slotsOf(w))-w.load())
		}
	}
	for _, w := range c.workers {
		if room == 0 {
			break
		}
		slots := c.slotsOf(w)
		if !w.available() || slots == 0 || now.Before(w.shedAt) {
			continue
		}
		excess := w.load() - unstarted[w] - slots
		if excess <= 0 {
			continue
		}
		n := min(excess, room)
		room -= n
		w.shedAt = now.Add(shedCooldown)
		ps := started[w]
		slices.SortFunc(ps, func(a, b *pendingJob) int { return cmp.Compare(a.stateBytes, b.stateBytes) })
		prefer := make([]string, len(ps))
		for i, p := range ps {
			prefer[i] = attemptKey(p.job.ID, p.job.Attempt)
		}
		asks = append(asks, ask{w: w, n: n, prefer: prefer})
	}
	c.mu.Unlock()

	for _, a := range asks {
		c.log.Debug("wings: asking a worker to hand back jobs it has no slot for", "worker", a.w.id, "jobs", a.n)
		c.askShed(a.w, a.n, a.prefer)
	}
}

func (c *Cluster) askShed(w *workerConn, n int, prefer []string) {
	if w.control == nil || w.dead.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(w.ctx), 10*time.Second)
	defer cancel()
	if _, err := w.control.Append(ctx, []controlEnvelope{{Shed: n, Prefer: prefer}}); err != nil {
		c.log.Debug("wings: could not ask a worker to hand back jobs", "worker", w.id, "err", err)
	}
}

// overloadMove is one running job to move off a worker with more work than its
// CPUs can do.
type overloadMove struct {
	from *workerConn
	job  string
	// attempt is the one to hand back, slots how many it gives up with it.
	attempt, slots int
}

// moveFromOverloaded moves a running job from each worker that says it would
// stay busy without it, as long as another has slots and CPU free. The worker
// gives up the job's slots, so nothing takes its place.
func (c *Cluster) moveFromOverloaded(now time.Time) {
	c.mu.Lock()
	moves := c.overloadMovesLocked(now)
	c.mu.Unlock()
	c.handBackOverloaded(moves)
}

func (c *Cluster) handBackOverloaded(moves []overloadMove) {
	for _, m := range moves {
		c.log.Info("wings: moving a job off an overloaded worker", "worker", m.from.id, "job", m.job, "slots", m.slots)
		if m.from.control == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(m.from.ctx), 10*time.Second)
		if _, err := m.from.control.Append(ctx, []controlEnvelope{{Job: m.job, Attempt: m.attempt, HandBack: true, GiveUp: m.slots}}); err != nil {
			c.log.Debug("wings: could not ask a worker to hand back a job", "worker", m.from.id, "err", err)
		}
		cancel()
	}
}

// overloadMovesLocked plans the moves moveFromOverloaded makes: of the jobs cheap
// to move, the one with the least history. Call with mu held.
func (c *Cluster) overloadMovesLocked(now time.Time) []overloadMove {
	overloaded := func(w *workerConn) bool {
		return w.available() && w.stats != nil && w.stats.Spare && w.load() <= c.slotsOf(w) && !now.Before(w.shedAt)
	}
	if !slices.ContainsFunc(c.workers, overloaded) {
		return nil
	}
	room := 0
	for _, w := range c.workers {
		if w.available() && !w.vacating && !w.cpuFull() && (w.stats == nil || !w.stats.Spare) {
			room += max(0, c.slotsOf(w)-w.load())
		}
	}
	on := map[*workerConn][]*pendingJob{}
	for _, p := range c.pending {
		switch {
		case p.worker != nil:
			on[p.worker] = append(on[p.worker], p)
		case p.wantsSlot():
			room--
		}
	}
	var moves []overloadMove
	settle := c.packAfterLocked()
	for _, w := range c.workers {
		if !overloaded(w) {
			continue
		}
		var best *pendingJob
		for _, p := range on[w] {
			if p.started.IsZero() || p.blocked || max(1, p.weight) > min(room, c.slotsOf(w)-1) {
				continue
			}
			if bytes, ok := c.packCost(p, now, settle); !ok || bytes > packMaxBytes {
				continue
			}
			if best == nil || p.stateBytes < best.stateBytes {
				best = p
			}
		}
		if best == nil {
			continue
		}
		n := max(1, best.weight)
		room -= n
		w.shedAt = now.Add(shedCooldown)
		// At once, so the job is not placed back here before the worker reports
		// its new size.
		st := *w.stats
		st.Slots -= n
		st.Spare = false
		w.stats = &st
		moves = append(moves, overloadMove{from: w, job: best.job.ID, attempt: best.job.Attempt, slots: n})
	}
	return moves
}
