package wings

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/ligustah/wings/flow"
)

// A slot is held by a running thread, not a job: a thread that waits gives its
// slot up and takes one again when the wait ends, so a worker's load is what it
// is running rather than what it holds.

// slots is a pool of a worker's running slots. A freed slot goes first to a
// thread resuming a wait, then to one not yet started.
type slots struct {
	mu     sync.Mutex
	total  int
	free   int
	urgent []slotWaiter
	normal []slotWaiter

	// wait records, in seconds, how long each slot taken was waited for, by
	// whether the thread was starting or resuming from a wait.
	wait metric.Float64Histogram
}

var (
	slotForStart  = metric.WithAttributeSet(attribute.NewSet(attribute.String("for", "start")))
	slotForResume = metric.WithAttributeSet(attribute.NewSet(attribute.String("for", "resume")))
)

func slotFor(urgent bool) metric.RecordOption {
	if urgent {
		return slotForResume
	}
	return slotForStart
}

type slotWaiter struct {
	ch    chan struct{}
	n     int
	since time.Time
}

func newSlots(n int) *slots {
	wait, _ := noop.Meter{}.Float64Histogram("")
	return &slots{total: n, free: n, wait: wait}
}

// contended reports whether a thread is waiting for a slot — the signal that a
// running thread's slice is worth preempting.
func (s *slots) contended() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.urgent) > 0 || len(s.normal) > 0
}

// acquire takes n slots, waiting until they are free. urgent puts the caller
// ahead of every non-urgent waiter; waiters are served in order, so a big job is
// not passed over by small ones for good.
func (s *slots) acquire(ctx context.Context, urgent bool, n int) error {
	s.mu.Lock()
	if s.free >= n && (urgent && len(s.urgent) == 0 || len(s.urgent) == 0 && len(s.normal) == 0) {
		s.free -= n
		s.mu.Unlock()
		s.wait.Record(ctx, 0, slotFor(urgent))
		return nil
	}
	w := slotWaiter{ch: make(chan struct{}, 1), n: n, since: time.Now()}
	ch := w.ch
	if urgent {
		s.urgent = append(s.urgent, w)
	} else {
		s.normal = append(s.normal, w)
	}
	s.mu.Unlock()

	select {
	case <-ch:
		s.wait.Record(ctx, time.Since(w.since).Seconds(), slotFor(urgent))
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		s.urgent = without(s.urgent, ch)
		s.normal = without(s.normal, ch)
		s.mu.Unlock()
		select {
		case <-ch:
			// Handed the slots as we left; give them back.
			s.release(n)
		default:
			s.mu.Lock()
			s.handOut()
			s.mu.Unlock()
		}
		return ctx.Err()
	}
}

// slotUsage is a snapshot of a worker's slots: how many it has, how many are
// held, how many threads wait for one, split into those not yet started and
// those resuming a wait, and how long the longest of them has waited.
type slotUsage struct {
	total, held, queued, ready int
	oldest                     time.Duration
}

func (s *slots) usage(now time.Time) slotUsage {
	s.mu.Lock()
	defer s.mu.Unlock()
	u := slotUsage{total: s.total, held: s.total - s.free, queued: len(s.normal), ready: len(s.urgent)}
	for _, q := range [][]slotWaiter{s.urgent, s.normal} {
		if len(q) > 0 {
			u.oldest = max(u.oldest, now.Sub(q[0].since))
		}
	}
	return u
}

// size is how many slots the pool has.
func (s *slots) size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.total
}

// resize makes the pool n slots. Shrinking takes effect as held slots are
// released: no running thread is stopped.
func (s *slots) resize(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.free += n - s.total
	s.total = n
	s.handOut()
}

// release gives n slots up: to the waiters in turn, urgent ones first, for as
// long as the first in line fits, the rest back to the pool.
func (s *slots) release(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.free += n
	s.handOut()
}

// handOut serves the waiters the free slots fit. Call with mu held.
func (s *slots) handOut() {
	for {
		q := &s.urgent
		if len(*q) == 0 {
			q = &s.normal
		}
		if len(*q) == 0 || (*q)[0].n > s.free {
			return
		}
		s.free -= (*q)[0].n
		(*q)[0].ch <- struct{}{}
		*q = (*q)[1:]
	}
}

func without(waiters []slotWaiter, ch chan struct{}) []slotWaiter {
	for i, w := range waiters {
		if w.ch == ch {
			return append(waiters[:i], waiters[i+1:]...)
		}
	}
	return waiters
}

// parkReport is how long a thread must be parked before the coordinator is told.
var parkReport = 100 * time.Millisecond

// jobSlot is the one slot an attempt holds, shared by every in-process thread of
// it: the slot tracks whether any of them is running.
type jobSlot struct {
	n   *workerNode
	job jobEnvelope

	// weight is how many of the worker's slots the job takes; see jobWeight.
	weight int

	mu   sync.Mutex
	held bool
	// blocked is how many of the job's threads are parked and reported to
	// the coordinator; the job is reported woken when the last resumes.
	blocked int
	// evicting is set while the worker is evicting this job to reload it in place
	// (yield.go), so the park's resume does not report a wake the worker will drive
	// itself — the coordinator sees Evicted, then Woke on the reload, not a wake now.
	evicting atomic.Bool
	// preemptTimer fires while a thread holds the slot running, to preempt it after
	// preemptAfter and let another have a turn (yield.go). Stopped when it parks or
	// finishes, so only running time counts. Guarded by mu.
	preemptTimer *time.Timer
	// checkpoint is the latest progress the attempt has committed, so a reload in
	// place resumes from there rather than restarting. Guarded by mu.
	checkpoint []byte
}

func (s *jobSlot) setCheckpoint(b []byte) {
	s.mu.Lock()
	s.checkpoint = b
	s.mu.Unlock()
}

func (s *jobSlot) lastCheckpoint() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.checkpoint
}

func (s *jobSlot) take(ctx context.Context, urgent bool) error {
	s.mu.Lock()
	if s.held {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()
	if err := s.n.slots.acquire(ctx, urgent, max(1, s.weight)); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.held {
		// Another thread of the job took the job's share meanwhile; one is enough.
		s.n.slots.release(max(1, s.weight))
		return nil
	}
	s.held = true
	if s.n.preemptAfter > 0 {
		s.preemptTimer = time.AfterFunc(s.n.preemptAfter, s.maybePreempt)
	}
	return nil
}

// maybePreempt preempts this thread once it has held its slot a full slice, but
// only while another thread is waiting for a slot — an idle worker does not churn.
// With no waiter it waits another slice and checks again.
func (s *jobSlot) maybePreempt() {
	s.mu.Lock()
	held := s.held
	s.mu.Unlock()
	if !held {
		return
	}
	if s.n.slots.contended() {
		s.n.preempt(s.job.ID, s.job.Attempt)
		return
	}
	s.mu.Lock()
	if s.held {
		s.preemptTimer = time.AfterFunc(s.n.preemptAfter, s.maybePreempt)
	}
	s.mu.Unlock()
}

func (s *jobSlot) give() {
	s.mu.Lock()
	held := s.held
	s.held = false
	if s.preemptTimer != nil {
		s.preemptTimer.Stop()
		s.preemptTimer = nil
	}
	s.mu.Unlock()
	if held {
		s.n.slots.release(max(1, s.weight))
	}
}

// Park implements [flow.Parker]: the thread gives the slot up and takes one back
// (ahead of new work) when its wait ends. A lasting wait is reported to the
// coordinator; a longer one has the attempt unloaded (yield.go).
func (s *jobSlot) Park(ctx context.Context, w flow.Wait) func(context.Context) error {
	s.give()
	reported := make(chan struct{})
	timer := time.AfterFunc(parkReport, func() {
		s.mu.Lock()
		s.blocked++
		first := s.blocked == 1
		s.mu.Unlock()
		if first {
			s.beat(ctx, beatEnvelope{Job: s.job.ID, Attempt: s.job.Attempt, Wait: w.On})
		}
		close(reported)
	})
	var unload *time.Timer
	switch {
	case s.n.unloads(w):
		unload = time.AfterFunc(unloadAfter, func() { s.n.unload(s.job, w) })
	case s.n.evicts(w):
		unload = time.AfterFunc(p2pEvictAfter, func() {
			s.evicting.Store(true)
			s.n.evict(s.job, w)
		})
	}
	return func(ctx context.Context) error {
		if unload != nil {
			unload.Stop()
		}
		if !timer.Stop() {
			<-reported
			s.mu.Lock()
			s.blocked--
			last := s.blocked == 0
			s.mu.Unlock()
			// An eviction reports no wake here: the worker keeps the job and drives
			// its reload, telling the coordinator Evicted now and Woke then.
			if last && !s.evicting.Load() {
				s.beat(ctx, beatEnvelope{Job: s.job.ID, Attempt: s.job.Attempt, Woke: true})
			}
		}
		s.n.waitingForSlot(s, true)
		defer s.n.waitingForSlot(s, false)
		return s.take(ctx, true)
	}
}

func (s *jobSlot) beat(ctx context.Context, b beatEnvelope) {
	if err := s.n.sendBeat(ctx, b); err != nil {
		s.n.log.Debug("wings: could not report a thread's wait", "job", s.job.ID, "err", err)
	}
}
