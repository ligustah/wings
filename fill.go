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
	// fillFull is the share of its CPUs busy at which a machine counts as full;
	// below fillRoom it has room for another job.
	fillFull = 0.95
	fillRoom = 0.85
	// fillProbe is how often a worker whose CPUs are full tries a job fewer, to
	// find the fewest that keep them full as work gets heavier.
	fillProbe = 5 * time.Minute
	// fillReserve is the share of its machine's memory a worker leaves free when
	// it adds jobs.
	fillReserve = 0.1
)

// fillSample is one look at a worker filling its CPUs: the share of the
// machine's CPU time that was busy since the last, its slots held, the threads
// waiting for one, and the most slots its memory holds.
type fillSample struct {
	busy          float64
	held, waiting int
	memCap        int
}

// cpuFiller decides how many slots a worker runs to keep its machine's CPUs
// busy. It grows while threads wait and the CPUs have room, by the CPU one job
// uses, and while they are full it tries a slot fewer every fillProbe, keeping
// it if they stay full.
type cpuFiller struct {
	slots, max int

	since   time.Time
	sum     float64
	n       int
	starved bool

	// probeFrom is the size before a slot-fewer probe, zero when not probing.
	probeFrom int
	nextProbe time.Time
}

func newCPUFiller(slots, max int, now time.Time) *cpuFiller {
	f := &cpuFiller{slots: min(slots, max), max: max, nextProbe: now.Add(fillProbe)}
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
	f.sum += s.busy
	f.n++
	f.starved = f.starved && s.waiting > 0
	if f.n < 3 || now.Sub(f.since) < fillWindow {
		return f.slots
	}
	u := f.sum / float64(f.n)
	switch {
	case f.probeFrom > 0:
		if u < fillFull {
			f.slots = f.probeFrom
		}
		f.probeFrom = 0
		f.nextProbe = now.Add(fillProbe)
	case u >= fillFull:
		if f.slots > 1 && !now.Before(f.nextProbe) {
			f.probeFrom = f.slots
			f.slots--
		}
	case u < fillRoom && f.starved:
		want := 2 * f.slots
		if u > 0 {
			want = min(want, int(math.Ceil(float64(f.slots)/u)))
		}
		f.slots = max(f.slots, min(want, f.max, s.memCap))
	}
	f.restart(now)
	return f.slots
}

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

// fillCPU resizes the worker's slots every workerStatsInterval to keep its
// machine's CPUs busy, at most max, until ctx ends.
func (n *workerNode) fillCPU(ctx context.Context, max int) {
	f := newCPUFiller(n.slots.size(), max, time.Now())
	n.slots.resize(f.slots)
	meter := newCPUMeter()
	mem := []metrics.Sample{{Name: "/memory/classes/total:bytes"}}
	t := time.NewTicker(workerStatsInterval)
	defer t.Stop()
	for {
		var now time.Time
		select {
		case <-ctx.Done():
			return
		case now = <-t.C:
		}
		busy, ok := meter.read()
		if !ok {
			continue
		}
		metrics.Read(mem)
		u := n.slots.usage(now)
		want := f.next(now, fillSample{busy: busy, held: u.held, waiting: u.queued + u.ready, memCap: fillMemCap(u.held, uint64Of(mem[0]))})
		if want != u.total {
			n.slots.resize(want)
			n.log.Debug("wings: worker resized to fill its CPUs", "slots", want, "was", u.total, "cpu", math.Round(busy*100)/100)
		}
	}
}
