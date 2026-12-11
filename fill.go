package wings

import (
	"context"
	"math"
	"runtime"
	"runtime/metrics"
	"time"
)

const (
	// fillWindow is how long a worker filling its CPUs watches them at one size,
	// all its slots held, before it resizes.
	fillWindow = 30 * time.Second
	// fillLoad is the load a worker filling its CPUs aims for: runnable work per
	// CPU, so above 1 a little is always ready to take a CPU that frees up.
	fillLoad = 1.1
	// fillSlack is how far the load may stray from fillLoad before a resize, so
	// noise does not flip the size back and forth.
	fillSlack = 0.05
	// fillReserve is the share of its machine's memory a worker leaves free when
	// it adds jobs.
	fillReserve = 0.1
	// fillTick is how often a worker filling its CPUs counts its runnable work.
	fillTick = 250 * time.Millisecond
)

// fillSample is one look at a worker filling its CPUs: its load, how much
// runnable work it had per CPU since the last look, its slots held, the
// threads waiting for one, and the most slots its memory holds.
type fillSample struct {
	load          float64
	held, waiting int
	memCap        int
}

// cpuFiller decides how many slots a worker runs to hold its load at fillLoad:
// it takes the load one job adds as the window's load over its slots, and sizes
// to the fewest that reach fillLoad. It grows only while threads wait.
type cpuFiller struct {
	slots, max int

	since   time.Time
	sum     float64
	n       int
	starved bool
}

func newCPUFiller(slots, max int, now time.Time) *cpuFiller {
	f := &cpuFiller{slots: min(slots, max), max: max}
	f.restart(now)
	return f
}

func (f *cpuFiller) restart(now time.Time) {
	f.since, f.sum, f.n, f.starved = now, 0, 0, true
}

// next takes a sample and returns how many slots to run with. Only samples with
// every slot held count: until then the last resize has not taken effect, or
// there is too little work to tell.
func (f *cpuFiller) next(now time.Time, s fillSample) int {
	if s.held != f.slots {
		f.restart(now)
		return f.slots
	}
	f.sum += s.load
	f.n++
	f.starved = f.starved && s.waiting > 0
	if f.n < 3 || now.Sub(f.since) < fillWindow {
		return f.slots
	}
	load := f.sum / float64(f.n)
	perJob := load / float64(f.slots)
	switch {
	case load < fillLoad-fillSlack && f.starved:
		want := 2 * f.slots
		if perJob > 0 {
			want = min(want, int(math.Ceil(fillLoad/perJob-1e-9)))
		}
		f.slots = max(f.slots, min(want, f.max, s.memCap))
	case load > fillLoad+fillSlack:
		f.slots = max(1, min(f.slots, int(math.Ceil(fillLoad/perJob-1e-9))))
	}
	f.restart(now)
	return f.slots
}

// goLoad is this process's goroutines running or ready to run per CPU it may
// use, not counting the caller.
func goLoad(s []metrics.Sample) float64 {
	metrics.Read(s)
	procs := max(1, uint64Of(s[2]))
	return math.Max(0, float64(uint64Of(s[0])+uint64Of(s[1]))-1) / float64(procs)
}

var goLoadMetrics = []string{"/sched/goroutines/running:goroutines", "/sched/goroutines/runnable:goroutines", "/sched/gomaxprocs:threads"}

// cpuMeter reads the share of this machine's CPU time that was busy since its
// last reading, or of this process's where the machine's cannot be read.
type cpuMeter struct {
	machine     bool
	busy, total float64
	at          time.Time
}

func newCPUMeter() *cpuMeter {
	m := &cpuMeter{}
	m.busy, m.total, m.machine = cpuTimes()
	if !m.machine {
		m.at = time.Now()
		cpu, _ := processCPU()
		m.busy = float64(cpu)
	}
	return m
}

func (m *cpuMeter) read() (float64, bool) {
	busy, total, ok := 0.0, 0.0, false
	if m.machine {
		busy, total, ok = cpuTimes()
	} else {
		var cpu time.Duration
		cpu, ok = processCPU()
		busy = float64(cpu)
		now := time.Now()
		total = m.total + float64(now.Sub(m.at))*float64(runtime.GOMAXPROCS(0))
		m.at = now
	}
	if !ok || total <= m.total {
		return 0, false
	}
	share := (busy - m.busy) / (total - m.total)
	m.busy, m.total = busy, total
	return min(max(share, 0), 1), true
}

// fillMemCap is the most slots this machine's memory holds, judged by what the
// held ones take of this process's memory; unbounded before any is held.
func fillMemCap(held int, processBytes uint64) int {
	if held <= 0 || processBytes == 0 {
		return math.MaxInt
	}
	perJob := float64(processBytes) / float64(held)
	total := machineMemoryGB() * (1 << 30)
	if avail := float64(availableMemory()); avail > 0 {
		return held + int(math.Max(0, avail-fillReserve*total)/perJob)
	}
	if total > 0 {
		return int((1 - fillReserve) * total / perJob)
	}
	return math.MaxInt
}

// fillCPU resizes the worker's slots to hold its load at fillLoad, at most
// max, until ctx ends. The load is the larger of the process's runnable
// goroutines per CPU and the machine's busy share, so work run outside Go is
// seen too, though only up to full.
func (n *workerNode) fillCPU(ctx context.Context, max int) {
	f := newCPUFiller(n.slots.size(), max, time.Now())
	n.slots.resize(f.slots)
	meter := newCPUMeter()
	mem := []metrics.Sample{{Name: "/memory/classes/total:bytes"}}
	load := make([]metrics.Sample, len(goLoadMetrics))
	for i, name := range goLoadMetrics {
		load[i].Name = name
	}
	var sum float64
	var counted int
	t := time.NewTicker(fillTick)
	defer t.Stop()
	last := time.Now()
	for {
		var now time.Time
		select {
		case <-ctx.Done():
			return
		case now = <-t.C:
		}
		sum += goLoad(load)
		counted++
		if now.Sub(last) < workerStatsInterval {
			continue
		}
		last = now
		busy, ok := meter.read()
		if !ok {
			busy = 0
		}
		l := math.Max(sum/float64(counted), busy)
		sum, counted = 0, 0
		metrics.Read(mem)
		u := n.slots.usage(now)
		want := f.next(now, fillSample{load: l, held: u.held, waiting: u.queued + u.ready, memCap: fillMemCap(u.held, uint64Of(mem[0]))})
		if want != u.total {
			n.slots.resize(want)
			n.log.Debug("wings: worker resized to fill its CPUs", "slots", want, "was", u.total, "load", math.Round(l*100)/100)
		}
	}
}
