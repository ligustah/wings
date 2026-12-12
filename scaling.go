package wings

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"
)

// Scaling makes the worker count follow the queue, from the queue alone, so the
// same policy adds a goroutine, a child process, or a cloud VM. The zero value
// is a fixed fleet of [Config.Workers] — the same policy with Min and Max equal,
// which is still maintained: a dead or preempted worker is replaced.
type Scaling struct {
	// Min is the floor, held even with no work. 0 is read as 1.
	Min int
	// Max is the ceiling; setting it enables autoscaling. With a cloud target it
	// is a spend limit.
	Max int

	// JobsPerWorker is how much backlog one worker should carry: workers wanted
	// is outstanding jobs divided by this. Defaults to [Config.Concurrency], else 1.
	JobsPerWorker int

	// IdleTimeout is how long a worker must be idle before it is retired.
	// Unset, it is how long the last launch took to bring a worker up (at
	// least 10s, and 60s until a launch has been timed): idle longer than a
	// replacement takes to boot costs more than booting one.
	IdleTimeout time.Duration

	// Interval is how often the policy is evaluated. Defaults to 2s.
	Interval time.Duration

	// MaxStep bounds how many workers one decision may add. Defaults to Max.
	// Lower it when provisioning is slow or rate-limited.
	MaxStep int
}

func (s Scaling) enabled() bool { return s.Max > 0 }

// fixed reports whether the fleet holds one size.
func (s Scaling) fixed() bool { return s.Min == s.Max }

// fixedFleet is the policy a plain worker count means: n workers, kept at n.
func fixedFleet(n int) Scaling { return Scaling{Min: n, Max: n} }

func (s Scaling) validate() error {
	if !s.enabled() {
		return nil
	}
	if s.Min < 0 {
		return fmt.Errorf("wings: Scaling.Min is %d; it cannot be negative", s.Min)
	}
	if s.Max < s.Min {
		return fmt.Errorf("wings: Scaling.Max (%d) is below Scaling.Min (%d)", s.Max, s.Min)
	}
	if s.JobsPerWorker < 0 {
		return fmt.Errorf("wings: Scaling.JobsPerWorker is %d; it cannot be negative", s.JobsPerWorker)
	}
	return nil
}

// withDefaults fills the blanks, once at Start. concurrency is
// [Config.Concurrency], the default for JobsPerWorker.
func (s Scaling) withDefaults(concurrency int) Scaling {
	if !s.enabled() {
		return s
	}
	if s.Min < 1 {
		s.Min = 1
	}
	if s.Max < s.Min {
		s.Max = s.Min
	}
	if s.JobsPerWorker < 1 {
		s.JobsPerWorker = max(concurrency, 1)
	}
	if s.Interval <= 0 {
		s.Interval = 2 * time.Second
	}
	if s.MaxStep < 1 {
		s.MaxStep = s.Max
	}
	return s
}

// initialWorkers is how many to start with: the floor when autoscaling, and
// whatever was configured otherwise.
func (s Scaling) initialWorkers(configured int) int {
	if !s.enabled() {
		return configured
	}
	return s.Min
}

// largestWorkerLocked is the most slots a live worker has reported, or may yet
// grow to, at least one: what a new worker is taken to carry when each sizes
// itself by its machine. The largest, so a scale-up launches too few rather than
// too many, and the next decision adds what is still short. Call with mu held.
func (c *Cluster) largestWorkerLocked() int {
	n := 1
	for _, w := range c.workers {
		if w.available() && w.stats != nil {
			n = max(n, w.stats.Slots, w.stats.MaxSlots)
		}
	}
	return n
}

// sizeWait is how long a scale-up waits for a worker that just joined to say how
// many slots it has; the first report is sent at once.
const sizeWait = 15 * time.Second

// unsizedCapLocked is the most workers a scale-up may add while no live worker
// has said how many slots it has, when a backlog cannot be told in workers:
// none while one that just joined is about to say, then one, to learn it. Call
// with mu held.
func (c *Cluster) unsizedCapLocked(now time.Time) int {
	if !c.slotsPerWorkerVary {
		return math.MaxInt
	}
	waiting := false
	for _, w := range c.workers {
		if !w.available() {
			continue
		}
		if w.stats != nil {
			return math.MaxInt
		}
		waiting = waiting || now.Sub(w.joined) < sizeWait
	}
	if waiting {
		return 0
	}
	return 1
}

// want is how many workers the backlog calls for, rounded up and clamped to the
// bounds.
func (s Scaling) want(outstanding int) int {
	n := (outstanding + s.JobsPerWorker - 1) / s.JobsPerWorker
	return min(max(n, s.Min), s.Max)
}

// wantVaryingLocked is want for workers that size themselves, whose sizes can
// differ: the live ones are kept, and as many added as carry what is past the
// most those may grow to hold. JobsPerWorker is what a new one is taken to carry.
// Call with mu held.
func (c *Cluster) wantVaryingLocked(s Scaling, outstanding int) int {
	live, holds := 0, 0
	for _, w := range c.workers {
		if !w.available() {
			continue
		}
		live++
		if w.stats == nil {
			holds += s.JobsPerWorker
			continue
		}
		holds += max(1, w.stats.Slots, w.stats.MaxSlots)
	}
	short := outstanding - holds
	if short <= 0 {
		return min(s.want(outstanding), max(live, s.Min))
	}
	return min(max(live+(short+s.JobsPerWorker-1)/s.JobsPerWorker, s.Min), s.Max)
}

// autoscale evaluates the policy on a timer until the cluster stops. One
// goroutine, each decision carried out synchronously, so a slow provision cannot
// answer the same backlog twice.
func (c *Cluster) autoscale() {
	s := c.cfg.Scaling
	t := time.NewTicker(s.Interval)
	defer t.Stop()

	for {
		select {
		case <-c.policyCtx.Done():
			return
		case <-t.C:
		}
		c.scaleOnce()
	}
}

func (c *Cluster) scaleOnce() {
	s := c.cfg.Scaling

	now := time.Now()
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	var wanting []*pendingJob
	for _, p := range c.pending {
		if p.wantsSlot() {
			wanting = append(wanting, p)
		}
	}
	outstanding := c.slotsTakenLocked(wanting)
	unserved := c.unservedLocked(now)
	idleAfter := c.idleTimeoutLocked()
	want := s.want(outstanding)
	if c.slotsPerWorkerVary {
		s.JobsPerWorker = c.largestWorkerLocked()
		want = c.wantVaryingLocked(s, outstanding)
	}
	live, idle, emptied := 0, []*workerConn(nil), []*workerConn(nil)
	for _, w := range c.workers {
		if !w.available() {
			continue
		}
		live++
		switch {
		case w.inflight != 0 || w.idleSince.IsZero():
		case w.vacating:
			emptied = append(emptied, w)
		case now.Sub(w.idleSince) >= idleAfter:
			idle = append(idle, w)
		}
	}
	costliestFirst := func(a, b *workerConn) int { return cmp.Compare(b.price(), a.price()) }
	slices.SortStableFunc(emptied, costliestFirst)
	slices.SortStableFunc(idle, costliestFirst)
	releasing := c.releasing
	unsized := c.unsizedCapLocked(now)
	c.mu.Unlock()

	// A worker packing emptied is retired at once: the rest were found to have
	// room for its threads, and an idle node costs as much as a busy one.
	if n := min(len(emptied), live-max(1, s.Min)); n > 0 {
		c.scaleDown(n, emptied)
		live, releasing = live-n, releasing+n
	}

	// A new worker only gets what the live ones will not have started by the
	// time it is up, so above the floor no more are added than that keeps busy.
	fill := max((unserved+s.JobsPerWorker-1)/s.JobsPerWorker, s.Min-live)
	switch {
	case want > live && fill > 0 && !now.Before(c.scaleUpAt):
		c.scaleUp(min(want-live, fill, s.MaxStep, s.Max-live-releasing, max(unsized, s.Min-live)), outstanding)
	case want < live:
		c.scaleDown(live-want, idle)
	}
}

// Idle timeouts when [Scaling.IdleTimeout] is unset: before any launch has been
// timed, and the least a timed boot is taken as.
const (
	defaultIdleTimeout = 60 * time.Second
	minIdleTimeout     = 10 * time.Second
)

// idleTimeoutLocked is how long a worker may idle before it is retired. Call with
// mu held.
func (c *Cluster) idleTimeoutLocked() time.Duration {
	if t := c.cfg.Scaling.IdleTimeout; t > 0 {
		return t
	}
	if c.bootTime > 0 {
		return max(c.bootTime, minIdleTimeout)
	}
	return defaultIdleTimeout
}

// unservedLocked is how many slots are taken by the queued jobs the live workers
// will not have started by the time a worker launched now could be up, playing the slots
// forward by each function's typical run time. A slot whose job has no known run
// time is taken to stay busy. Until a launch has been timed, every queued job.
// Call with mu held.
func (c *Cluster) unservedLocked(now time.Time) int {
	const never = time.Duration(math.MaxInt64)
	boot := c.bootTime

	slots := 0
	for _, w := range c.workers {
		if w.available() {
			slots += max(1, c.slotsOf(w))
		}
	}
	var queued []*pendingJob
	onWorker := map[*workerConn][]*pendingJob{}
	for _, p := range c.pending {
		if !p.wantsSlot() {
			continue
		}
		if p.worker == nil || !p.worker.available() || p.started.IsZero() {
			queued = append(queued, p)
			continue
		}
		onWorker[p.worker] = append(onWorker[p.worker], p)
	}
	// A started job's thread that waited and woke needs a slot again, so a
	// worker's started jobs beyond its slots are waiting, not running.
	var free []time.Duration
	for w, ps := range onWorker {
		if n := c.slotsOf(w); n > 0 && len(ps) > n {
			slices.SortFunc(ps, func(a, b *pendingJob) int { return a.started.Compare(b.started) })
			queued = append(queued, ps[n:]...)
			ps = ps[:n]
		}
		for _, p := range ps {
			left := never
			if d, ok := c.runTime[p.job.Func]; ok {
				left = max(d-now.Sub(p.started), 0)
			}
			free = append(free, left)
		}
	}
	if boot <= 0 {
		return c.slotsTakenLocked(queued)
	}
	for len(free) < slots {
		free = append(free, 0)
	}
	if len(free) == 0 {
		return c.slotsTakenLocked(queued)
	}
	slices.SortFunc(queued, func(a, b *pendingJob) int { return a.since.Compare(b.since) })

	started := 0
	for _, p := range queued {
		i := 0
		for j, t := range free {
			if t < free[i] {
				i = j
			}
		}
		if free[i] >= boot {
			break
		}
		started++
		if d, ok := c.runTime[p.job.Func]; ok {
			free[i] += d
		} else {
			free[i] = never
		}
	}
	return c.slotsTakenLocked(queued[started:])
}

// slotsTakenLocked is how many slots ps take, each weighed as on the largest
// live worker. Call with mu held.
func (c *Cluster) slotsTakenLocked(ps []*pendingJob) int {
	var big *workerConn
	for _, w := range c.workers {
		if w.available() && w.stats != nil && (big == nil || w.stats.Slots > big.stats.Slots) {
			big = w
		}
	}
	if big == nil {
		return len(ps)
	}
	n := 0
	for _, p := range ps {
		n += jobWeight(p.job.Func, c.slotsOf(big), big.sizeOf())
	}
	return n
}

// noteRunTimeLocked folds one job's run time into its function's typical one.
// Call with mu held.
func (c *Cluster) noteRunTimeLocked(fn string, ran time.Duration) {
	if c.runTime == nil {
		c.runTime = map[string]time.Duration{}
	}
	if old, ok := c.runTime[fn]; ok {
		ran = old + (ran-old)/4
	}
	c.runTime[fn] = ran
}

func (c *Cluster) scaleUp(n, outstanding int) {
	if n <= 0 {
		return
	}
	c.log.Info("wings: scaling up", "add", n, "outstanding", outstanding)

	workers, err := c.launch(c.policyCtx, n)
	// What came up is used even when the rest did not.
	for _, w := range workers {
		c.adopt(w)
	}
	if err == nil {
		c.scaleFails, c.scaleUpAt = 0, time.Time{}
		return
	}
	if c.policyCtx.Err() != nil {
		return
	}
	// Not fatal: tried again later, backing off so a cloud out of capacity is not
	// asked every tick.
	c.scaleFails++
	wait := min(scaleRetryBase<<min(c.scaleFails-1, 8), scaleRetryMax)
	c.scaleUpAt = time.Now().Add(wait)
	c.log.Warn("wings: could not bring up every worker asked for; trying again later",
		"add", n, "got", len(workers), "retry_in", wait, "err", err)
}

// scaleRetryBase is the wait after a first short scale-up, doubling per shortfall
// in a row up to scaleRetryMax.
const (
	scaleRetryBase = 15 * time.Second
	scaleRetryMax  = 5 * time.Minute
)

// scaleDown retires up to n idle workers. Draining is marked under the lock that
// assigns work, so nothing is sent to a worker that is already closing.
func (c *Cluster) scaleDown(n int, idle []*workerConn) {
	if n <= 0 || len(idle) == 0 {
		return
	}

	var retire []*workerConn
	c.mu.Lock()
	for _, w := range idle {
		if len(retire) >= n {
			break
		}
		// Re-checked under the lock: a job may have landed since.
		if w.inflight != 0 || w.draining || w.dead.Load() {
			continue
		}
		w.draining = true
		c.noteWorkerLocked(w)
		retire = append(retire, w)
	}
	c.mu.Unlock()

	// Still in c.workers, so their output is still being mirrored while they
	// drain; marked draining, so nothing new is sent.
	for _, w := range retire {
		c.drainOutputs(c.policyCtx, w, "")
	}

	// In p2p a retiring worker is also a broker holding stream replicas; move them
	// onto its peers while it still serves, before it is released below.
	c.retireP2PNodes(c.policyCtx, retire)

	// Stop drains and releases whatever is in c.workers, these included.
	if c.policyCtx.Err() != nil {
		return
	}

	c.mu.Lock()
	c.workers = slices.DeleteFunc(c.workers, func(w *workerConn) bool {
		return slices.Contains(retire, w)
	})
	c.releasing += len(retire)
	c.mu.Unlock()
	// So the mirror drops them now rather than failing against a closing client.
	c.pokeOutputs()

	for _, w := range retire {
		// Deliberate, so the closing read error is not read as a lost worker.
		w.dead.Store(true)
		c.log.Info("wings: retiring idle worker", "worker", w.id)
		c.journal.record(journalEntry{Kind: journalWorkerGone, Worker: w.id, Err: "retired while idle"})
	}
	// Off the autoscaler: deleting a cloud machine takes most of a minute, and the
	// next decision, a scale-up for work that has just arrived, must not wait on it.
	c.wg.Go(func() {
		var releases sync.WaitGroup
		for _, w := range retire {
			releases.Go(func() {
				if err := c.releaseWorker(context.WithoutCancel(c.ctx), w, true); err != nil {
					c.log.Error("wings: retiring worker", "worker", w.id, "err", err)
				}
			})
		}
		releases.Wait()
		// A drained node is still a member and a registered broker: left in, the
		// controller keeps dialling it and keeps it in any replica set it did not
		// drain out of in time. Past Stop the whole cluster is going anyway.
		if c.ctx.Err() == nil {
			c.forceRemoveP2PNodes(retire)
		}
		c.mu.Lock()
		c.releasing -= len(retire)
		c.mu.Unlock()
	})
}

// wantsSlot reports whether p is demand for a worker slot: not waiting on a
// channel, a call or its own yield, not settled, and with an input to run. Call
// with mu held.
func (p *pendingJob) wantsSlot() bool {
	return !p.blocked && p.yield == nil && !p.incomplete && !p.finished()
}

// reapDead releases workers that died on their own, so a crashed worker's
// machine stops billing rather than lingering until Stop. Driven by the watchdog
// so it runs even with a fixed fleet.
func (c *Cluster) reapDead() {
	var reaped []*workerConn

	c.mu.Lock()
	c.workers = slices.DeleteFunc(c.workers, func(w *workerConn) bool {
		if w.dead.Load() && w.inflight == 0 {
			reaped = append(reaped, w)
			return true
		}
		return false
	})
	c.mu.Unlock()
	if len(reaped) > 0 {
		c.pokeOutputs()
	}

	// In p2p a dead worker is also a broker whose replica slots the controller
	// will not free on its own: it keeps its place in every set, so the set never
	// looks short of its replication factor. Evict it so repair re-replicates its
	// copies onto live brokers as soon as we know it is gone.
	c.forceRemoveP2PNodes(reaped)

	for _, w := range reaped {
		c.log.Info("wings: releasing dead worker", "worker", w.id)
		c.journal.record(journalEntry{Kind: journalWorkerGone, Worker: w.id, Err: "died"})
		if err := c.releaseWorker(context.WithoutCancel(c.ctx), w, true); err != nil {
			c.log.Error("wings: releasing dead worker", "worker", w.id, "err", err)
		}
	}
}
