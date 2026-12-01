package wings

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/ligustah/wings/flow"
)

// Packing empties a worker whose threads the others have room for, and the
// autoscaler retires it at once: a node costs the same busy or idle, so fewer,
// fuller nodes cost less. A worker is emptied only when moving everything on it
// is cheap. One that went idle on its own is left to the idle timeout.
// packAfter is how long a worker must have been emptiable before it is
// emptied, so a dip in the load does not move threads back and forth. A
// variable for tests.
var packAfter = 30 * time.Second

const (
	// packMaxBytes bounds the history an emptying may have replayed in all.
	packMaxBytes = 64 << 20
	// packMaxRedo bounds the work a running thread may lose: the time since its
	// history last grew or it last checkpointed, which a move has it do again.
	packMaxRedo = 15 * time.Second
)

// packAfterLocked is packAfter, or a boot if that takes longer: a worker
// retired and then launched again costs a boot. Call with mu held.
func (c *Cluster) packAfterLocked() time.Duration { return max(packAfter, c.bootTime) }

// packCost is what moving a job costs, and whether it can move at all. A
// thread parked on a channel in p2p cannot: only its worker can wake it. Nor
// can one placed within settle, so a thread is not moved on and on.
func (c *Cluster) packCost(p *pendingJob, now time.Time, settle time.Duration) (bytes int64, ok bool) {
	switch {
	case p.yield != nil || p.finished() || p.incomplete:
		return 0, false
	case !p.since.IsZero() && now.Sub(p.since) < settle:
		return 0, false
	case p.started.IsZero():
		return p.stateBytes, true
	case p.blocked:
		if c.p2p != nil && (p.wait == string(flow.WaitRecv) || p.wait == string(flow.WaitSend)) {
			return 0, false
		}
		return p.stateBytes, true
	}
	last := p.started
	for _, t := range []time.Time{p.historyAt, p.checkpointAt} {
		if t.After(last) {
			last = t
		}
	}
	return p.stateBytes, now.Sub(last) <= packMaxRedo
}

// pack empties the costliest worker the others can take every thread of (among
// equals, the one with least to move) once it has been so for the settle time,
// and asks again each settle time while it is not empty. It moves the worker's unstarted jobs itself and asks the worker to hand back
// the rest; placement passes the worker by meanwhile. Only an autoscaled fleet
// above its floor is packed: elsewhere an emptied worker is never retired.
func (c *Cluster) pack(now time.Time) {
	s := c.cfg.Scaling
	if !s.enabled() {
		return
	}
	type handBack struct {
		job     string
		attempt int
	}
	var (
		victim *workerConn
		queued []*pendingJob
		backs  []handBack
	)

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

	type option struct {
		w     *workerConn
		bytes int64
	}
	settle := c.packAfterLocked()
	var best *option
	for _, w := range live {
		if c.slotsOf(w) == 0 || len(live) <= max(1, s.Min) || len(on[w]) == 0 && !w.vacating {
			continue
		}
		var bytes int64
		movable := true
		for _, p := range on[w] {
			b, ok := c.packCost(p, now, settle)
			if !ok {
				movable = false
				break
			}
			bytes += b
		}
		if !movable || bytes > packMaxBytes {
			continue
		}
		room := -unplaced
		for _, o := range live {
			if o != w && !o.vacating {
				room += max(0, c.slotsOf(o)-o.load())
			}
		}
		if room < w.load() {
			continue
		}
		if best == nil || cmp.Or(cmp.Compare(best.w.price(), w.price()),
			cmp.Compare(len(on[w]), len(on[best.w])), cmp.Compare(bytes, best.bytes)) < 0 {
			best = &option{w: w, bytes: bytes}
		}
	}

	for _, w := range live {
		if w.vacating && (best == nil || best.w != w) {
			w.vacating = false
			c.noteWorkerLocked(w)
		}
	}
	switch {
	case best == nil:
		c.packCandidate = nil
	case best.w != c.packCandidate:
		c.packCandidate, c.packSince = best.w, now
	case now.Sub(c.packSince) >= settle:
		c.packSince = now
		if !best.w.vacating {
			best.w.vacating = true
			c.noteWorkerLocked(best.w)
		}
		if len(on[best.w]) == 0 {
			break
		}
		victim = best.w
		for _, p := range on[victim] {
			if p.started.IsZero() {
				queued = append(queued, p)
			} else {
				backs = append(backs, handBack{job: p.job.ID, attempt: p.job.Attempt})
			}
		}
	}
	c.mu.Unlock()

	if victim == nil {
		return
	}
	c.log.Info("wings: emptying a worker the others have room for, so it can be retired",
		"worker", victim.id, "queued", len(queued), "handed_back", len(backs))
	slices.SortFunc(queued, cheaperToMove)
	for _, p := range queued {
		c.move(p, fmt.Sprintf("packed: %s is being emptied", victim.id), movePacked, false, false)
	}
	if victim.control == nil || victim.dead.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(victim.ctx), 10*time.Second)
	defer cancel()
	msgs := make([]controlEnvelope, len(backs))
	for i, b := range backs {
		msgs[i] = controlEnvelope{Job: b.job, Attempt: b.attempt, HandBack: true}
	}
	if len(msgs) > 0 {
		if _, err := victim.control.Append(ctx, msgs); err != nil {
			c.log.Debug("wings: could not ask a worker to hand back its jobs", "worker", victim.id, "err", err)
		}
	}
}
