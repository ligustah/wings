package wings

import (
	"sync"
	"time"

	"github.com/ligustah/wings/flow"
)

// reportEvery is the most often an attempt's reports leave its worker.
const reportEvery = time.Second

// reportPump sends an attempt's latest [flow.Report] at most once per interval,
// off the caller's goroutine: a report is only ever superseded, so the ones in
// between are dropped, never queued.
type reportPump struct {
	every time.Duration
	send  func(flow.Report)

	mu     sync.Mutex
	latest flow.Report
	dirty  bool
	// busy says a send or a timer is already on its way and will pick latest up.
	busy    bool
	stopped bool
	last    time.Time
}

// newReportPump paces reports to every, or faster when the function's
// heartbeat bound needs them more often to stay alive.
func newReportPump(heartbeat time.Duration, send func(flow.Report)) *reportPump {
	every := reportEvery
	if heartbeat > 0 {
		every = min(every, heartbeat/4)
	}
	return &reportPump{every: every, send: send}
}

func (p *reportPump) set(r flow.Report) {
	p.mu.Lock()
	p.latest, p.dirty = r, true
	if p.busy || p.stopped {
		p.mu.Unlock()
		return
	}
	p.busy = true
	wait := p.every - time.Since(p.last)
	p.mu.Unlock()
	time.AfterFunc(max(0, wait), p.flush)
}

func (p *reportPump) flush() {
	p.mu.Lock()
	if p.stopped || !p.dirty {
		p.busy = false
		p.mu.Unlock()
		return
	}
	r := p.latest
	p.dirty = false
	p.mu.Unlock()

	p.send(r)

	p.mu.Lock()
	p.last = time.Now()
	again := p.dirty && !p.stopped
	p.busy = again
	p.mu.Unlock()
	if again {
		time.AfterFunc(p.every, p.flush)
	}
}

// stop drops whatever has not left yet; the attempt's result supersedes it.
func (p *reportPump) stop() {
	p.mu.Lock()
	p.stopped = true
	p.mu.Unlock()
}

// paceWindow is how far back a job's reports count towards its rate, so the
// estimate follows a job that speeds up or slows down.
const (
	paceWindow  = 2 * time.Minute
	paceSamples = 32
)

// pace estimates how fast one attempt's reported Done grows.
type pace struct {
	attempt int
	samples []paceSample
}

type paceSample struct {
	at   time.Time
	done int64
}

// note adds a report. A new attempt, or one that went back (resumed from an
// earlier checkpoint), starts the estimate afresh.
func (p *pace) note(attempt int, done int64, at time.Time) {
	if n := len(p.samples); attempt != p.attempt || (n > 0 && done < p.samples[n-1].done) {
		p.attempt, p.samples = attempt, p.samples[:0]
	}
	p.samples = append(p.samples, paceSample{at, done})
	cut := 0
	for cut < len(p.samples)-2 && at.Sub(p.samples[cut].at) > paceWindow {
		cut++
	}
	cut = max(cut, len(p.samples)-paceSamples)
	if cut > 0 {
		p.samples = append(p.samples[:0], p.samples[cut:]...)
	}
}

// rate is units per second over the window, zero until two reports apart in time.
func (p *pace) rate() float64 {
	if len(p.samples) < 2 {
		return 0
	}
	first, last := p.samples[0], p.samples[len(p.samples)-1]
	dt := last.at.Sub(first.at).Seconds()
	if dt <= 0 {
		return 0
	}
	return float64(last.done-first.done) / dt
}

// eta is when r should finish at the current rate; zero when that is unknown.
func (p *pace) eta(r flow.Report) time.Time {
	rate := p.rate()
	if r.Total <= 0 || r.Done >= r.Total || rate <= 0 || len(p.samples) == 0 {
		return time.Time{}
	}
	left := time.Duration(float64(r.Total-r.Done) / rate * float64(time.Second))
	return p.samples[len(p.samples)-1].at.Add(left)
}
