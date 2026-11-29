package wings

import (
	"context"
	"fmt"
	"slices"
	"time"
)

// rebalance moves jobs waiting unstarted on one worker's queue to a worker with
// less to do, so a worker that joined after submit is not left idle. Runs on the
// watchdog; a moved job does not count against its attempts.
func (c *Cluster) rebalance(now time.Time) {
	type move struct {
		p        *pendingJob
		from, to *workerConn
	}
	var moves []move

	c.mu.Lock()
	// Movable: jobs unstarted for at least a tick. Deepest in the queue first —
	// moving the head races the worker for it.
	queued := map[*workerConn][]*pendingJob{}
	for _, p := range c.pending {
		if p.worker == nil || !p.started.IsZero() || now.Sub(p.since) < rebalanceAfter {
			continue
		}
		queued[p.worker] = append(queued[p.worker], p)
	}
	for _, q := range queued {
		slices.SortFunc(q, func(a, b *pendingJob) int { return b.since.Compare(a.since) })
	}

	// Greedy on a copy of the loads: fullest movable worker to emptiest, while
	// the two are more than a job apart.
	load := map[*workerConn]int{}
	for _, w := range c.workers {
		if w.available() {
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
		moves = append(moves, move{p: p, from: from, to: to})
	}
	c.mu.Unlock()

	if len(moves) == 0 {
		return
	}
	c.log.Info("wings: moving queued jobs to workers with less to do", "jobs", len(moves),
		"from", moves[0].from.id, "to", moves[0].to.id)
	for _, m := range moves {
		c.move(m.p, fmt.Sprintf("rebalanced: queued on %s while %s had less to do", m.from.id, m.to.id), moveRebalanced, false, false)
	}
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
		w *workerConn
		n int
	}
	var asks []ask

	c.mu.Lock()
	unstarted := map[*workerConn]int{}
	for _, p := range c.pending {
		if p.worker != nil && p.started.IsZero() {
			unstarted[p.worker]++
		}
	}
	room := 0
	for _, w := range c.workers {
		if w.available() {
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
		asks = append(asks, ask{w: w, n: n})
	}
	c.mu.Unlock()

	for _, a := range asks {
		c.log.Info("wings: asking a worker to hand back jobs it has no slot for", "worker", a.w.id, "jobs", a.n)
		c.askShed(a.w, a.n)
	}
}

func (c *Cluster) askShed(w *workerConn, n int) {
	if w.control == nil || w.dead.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(w.ctx), 10*time.Second)
	defer cancel()
	if _, err := w.control.Append(ctx, []controlEnvelope{{Shed: n}}); err != nil {
		c.log.Debug("wings: could not ask a worker to hand back jobs", "worker", w.id, "err", err)
	}
}
