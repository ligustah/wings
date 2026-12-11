package wings

import (
	"cmp"
	"math"
	"net/http"
	"slices"
	"sync"
	"time"
)

// The UI's picture of how well the cluster keeps its slots busy: a sample of
// every worker's and function's slot use at a fixed interval, kept for a fixed
// window, plus the latest start waits and run times. All of it bounded, in
// memory, and only while the UI is served.

const (
	schedInterval = 2 * time.Second
	schedWindow   = 10 * time.Minute
	schedSamples  = int(schedWindow / schedInterval)
	schedDurCap   = 1024
)

// runCode labels the threads of run code, which name no function.
const runCode = "(run code)"

type schedCounts struct {
	Running  int `json:"running"`
	Blocked  int `json:"blocked"`
	Queued   int `json:"queued"`
	Unplaced int `json:"unplaced,omitempty"`
}

type schedSample struct {
	At       time.Time              `json:"at"`
	Slots    int                    `json:"slots"` // 0 when the workers choose their own
	Total    schedCounts            `json:"total"`
	Workers  map[string]workerCount `json:"-"`
	Funcs    map[string]schedCounts `json:"-"`
	Misplace int                    `json:"misplaced"`
}

type workerCount struct {
	schedCounts
	slots int
}

// durRing keeps the latest durations, oldest overwritten first.
type durRing struct {
	vals []time.Duration
	next int
	n    int // ever recorded
}

func (r *durRing) add(d time.Duration) {
	if len(r.vals) < schedDurCap {
		r.vals = append(r.vals, d)
	} else {
		r.vals[r.next] = d
	}
	r.next = (r.next + 1) % schedDurCap
	r.n++
}

type schedStats struct {
	mu      sync.Mutex
	samples []schedSample // ring of schedSamples
	next    int
	waits   durRing
	runs    map[string]*durRing
	// res is each worker's resource reports within the window, oldest first.
	res map[string][]workerStats
}

func newSchedStats() *schedStats {
	return &schedStats{runs: map[string]*durRing{}, res: map[string][]workerStats{}}
}

// resources records a worker's report, dropping reports, and workers, that
// have aged out of the window.
func (s *schedStats) resources(worker string, st workerStats) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.res[worker] = append(s.res[worker], st)
	cutoff := st.At.Add(-schedWindow)
	for id, rs := range s.res {
		i := 0
		for i < len(rs) && rs[i].At.Before(cutoff) {
			i++
		}
		switch {
		case i == len(rs):
			delete(s.res, id)
		case i > 0:
			s.res[id] = slices.Clone(rs[i:])
		}
	}
}

// onWorkerStats takes a worker's report of its own resource use.
func (c *Cluster) onWorkerStats(w *workerConn, st workerStats) {
	c.mu.Lock()
	if w.stats != nil && w.stats.Slots != st.Slots {
		c.log.Info("wings: worker resized", "worker", w.id, "slots", st.Slots, "was", w.stats.Slots, "cpu", math.Round(st.CPU*100)/100, "load", st.Load)
	}
	w.stats = &st
	c.keepReport(w, st)
	c.mu.Unlock()
	if c.sched != nil {
		c.sched.resources(w.id, st)
	}
}

func (s *schedStats) add(sm schedSample) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.samples) < schedSamples {
		s.samples = append(s.samples, sm)
	} else {
		s.samples[s.next] = sm
	}
	s.next = (s.next + 1) % schedSamples
}

// started records how long a job waited, from its dispatch to its start.
func (s *schedStats) started(wait time.Duration) {
	s.mu.Lock()
	s.waits.add(wait)
	s.mu.Unlock()
}

// finished records how long a job ran, by function.
func (s *schedStats) finished(fn string, ran time.Duration) {
	if fn == "" {
		fn = runCode
	}
	s.mu.Lock()
	r := s.runs[fn]
	if r == nil {
		r = &durRing{}
		s.runs[fn] = r
	}
	r.add(ran)
	s.mu.Unlock()
}

// sampleSched counts slot use every schedInterval until the cluster stops.
func (c *Cluster) sampleSched() {
	t := time.NewTicker(schedInterval)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case now := <-t.C:
			c.sched.add(c.schedSample(now))
			c.metrics.sample(c.ctx, now)
			if c.streamMetrics != nil {
				c.streamMetrics.sample(now)
			}
		}
	}
}

func (c *Cluster) schedSample(now time.Time) schedSample {
	c.mu.Lock()
	defer c.mu.Unlock()
	sm := schedSample{At: now, Workers: map[string]workerCount{}, Funcs: map[string]schedCounts{}}
	for _, w := range c.workers {
		if w.dead.Load() {
			continue
		}
		wc := workerCount{slots: c.cfg.Concurrency}
		if wc.slots <= 0 && w.stats != nil {
			wc.slots = w.stats.Slots
		}
		sm.Workers[w.id] = wc
		if !w.draining {
			sm.Slots += wc.slots
		}
	}
	for _, p := range c.pending {
		fn := p.job.Func
		if fn == "" {
			fn = runCode
		}
		fc := sm.Funcs[fn]
		var wc *workerCount
		if p.worker != nil {
			if v, ok := sm.Workers[p.worker.id]; ok {
				wc = &v
			}
		}
		switch p.state() {
		case "running":
			fc.Running++
			sm.Total.Running++
			if wc != nil {
				wc.Running++
			}
		case "blocked", "evicted":
			fc.Blocked++
			sm.Total.Blocked++
			if wc != nil {
				wc.Blocked++
			}
		case "dispatched":
			fc.Queued++
			sm.Total.Queued++
			if wc != nil {
				wc.Queued++
			}
		case "queued", "requeued":
			fc.Unplaced++
			sm.Total.Unplaced++
		}
		sm.Funcs[fn] = fc
		if wc != nil {
			sm.Workers[p.worker.id] = *wc
		}
	}
	// A worker runs no more than its slots; the rest it was handed started there
	// but wait for a slot, as when the whole run lands on the first worker up.
	for id, wc := range sm.Workers {
		if wc.slots > 0 && wc.Running > wc.slots {
			over := wc.Running - wc.slots
			wc.Running, wc.Queued = wc.slots, wc.Queued+over
			sm.Total.Running, sm.Total.Queued = sm.Total.Running-over, sm.Total.Queued+over
			sm.Workers[id] = wc
		}
	}
	// Misplaced: work queued on a full worker while another has a slot free.
	waiting, free := 0, 0
	for _, wc := range sm.Workers {
		waiting += wc.Queued
		if wc.slots > 0 {
			free += max(0, wc.slots-wc.Running)
		}
	}
	sm.Misplace = min(waiting, free)
	return sm
}

type schedView struct {
	IntervalMS int64             `json:"intervalMs"`
	Series     []schedSample     `json:"series"`
	Workers    []schedWorkerView `json:"workers"`
	Funcs      []schedFuncView   `json:"funcs"`
	Waits      durSummary        `json:"waits"`
	Threads    threadsView       `json:"threads"`
}

type schedWorkerView struct {
	ID string `json:"id"`
	// Busy is the mean slots running, Utilization that over the worker's slots
	// (absent when the worker chooses its own), Idle the share of samples with
	// nothing running or queued.
	Busy        float64  `json:"busy"`
	Blocked     float64  `json:"blocked"`
	Queued      float64  `json:"queued"`
	Utilization *float64 `json:"utilization,omitempty"`
	Idle        float64  `json:"idle"`
	Samples     int      `json:"samples"`
	// Resources are the worker's own reports in the window, oldest first.
	Resources []workerStats `json:"resources,omitempty"`
}

type schedFuncView struct {
	Fn string `json:"fn"`
	// Mean threads in each state across the window.
	Running  float64    `json:"running"`
	Blocked  float64    `json:"blocked"`
	Queued   float64    `json:"queued"`
	Unplaced float64    `json:"unplaced"`
	Runs     durSummary `json:"runs"`
}

type durSummary struct {
	N     int   `json:"n"`
	P50MS int64 `json:"p50Ms"`
	P95MS int64 `json:"p95Ms"`
	MaxMS int64 `json:"maxMs"`
}

func summarize(r *durRing) durSummary {
	if r == nil || len(r.vals) == 0 {
		return durSummary{}
	}
	v := slices.Clone(r.vals)
	slices.Sort(v)
	at := func(q float64) int64 { return v[int(q*float64(len(v)-1))].Milliseconds() }
	return durSummary{N: r.n, P50MS: at(.5), P95MS: at(.95), MaxMS: v[len(v)-1].Milliseconds()}
}

func (s *schedStats) view() schedView {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := schedView{IntervalMS: schedInterval.Milliseconds(), Waits: summarize(&s.waits)}
	// Oldest first; until the ring fills, next is its length.
	ordered := append(slices.Clone(s.samples[s.next:]), s.samples[:s.next]...)
	out.Series = ordered

	type wacc struct {
		run, blk, q, util float64
		idle, n           int
		slots             int
	}
	workers := map[string]*wacc{}
	type facc struct{ run, blk, q, un float64 }
	funcs := map[string]*facc{}
	for _, sm := range ordered {
		for id, wc := range sm.Workers {
			a := workers[id]
			if a == nil {
				a = &wacc{}
				workers[id] = a
			}
			a.n++
			a.run += float64(wc.Running)
			a.blk += float64(wc.Blocked)
			a.q += float64(wc.Queued)
			a.slots = wc.slots
			if wc.Running == 0 && wc.Queued == 0 {
				a.idle++
			}
		}
		for fn, fc := range sm.Funcs {
			a := funcs[fn]
			if a == nil {
				a = &facc{}
				funcs[fn] = a
			}
			a.run += float64(fc.Running)
			a.blk += float64(fc.Blocked)
			a.q += float64(fc.Queued)
			a.un += float64(fc.Unplaced)
		}
	}
	for id, a := range workers {
		n := float64(a.n)
		v := schedWorkerView{ID: id, Busy: a.run / n, Blocked: a.blk / n, Queued: a.q / n,
			Idle: float64(a.idle) / n, Samples: a.n}
		if a.slots > 0 {
			u := a.run / n / float64(a.slots)
			v.Utilization = &u
		}
		v.Resources = slices.Clone(s.res[id])
		out.Workers = append(out.Workers, v)
	}
	slices.SortFunc(out.Workers, func(a, b schedWorkerView) int { return cmp.Compare(a.ID, b.ID) })
	n := float64(max(1, len(ordered)))
	for fn, a := range funcs {
		out.Funcs = append(out.Funcs, schedFuncView{Fn: fn, Running: a.run / n, Blocked: a.blk / n,
			Queued: a.q / n, Unplaced: a.un / n, Runs: summarize(s.runs[fn])})
	}
	for fn, r := range s.runs {
		if funcs[fn] == nil {
			out.Funcs = append(out.Funcs, schedFuncView{Fn: fn, Runs: summarize(r)})
		}
	}
	slices.SortFunc(out.Funcs, func(a, b schedFuncView) int { return cmp.Compare(a.Fn, b.Fn) })
	return out
}

func (c *Cluster) handleSched(w http.ResponseWriter, _ *http.Request) {
	if c.sched == nil {
		writeJSON(w, schedView{IntervalMS: schedInterval.Milliseconds()})
		return
	}
	v := c.sched.view()
	v.Threads = c.metrics.view(c.ctx, time.Now())
	writeJSON(w, v)
}
