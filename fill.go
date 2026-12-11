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
	fillWindow = 15 * time.Second
	// fillFull is the busy share from which a machine's CPUs count as full.
	fillFull = 0.97
	// fillHold is how long a worker keeps its size after one slot fewer left its
	// CPUs short of full.
	fillHold = 10 * time.Minute
	// fillReserve is the share of its machine's memory a worker leaves free when
	// it adds jobs.
	fillReserve = 0.1
)

// cpuFiller decides how many slots a worker runs to keep its CPUs full. With
// every slot held it adds one while the CPUs are not full, and tries one fewer
// while they are: a full CPU does not say how many jobs it could do without.
type cpuFiller struct {
	slots, max int

	since time.Time
	busy  float64
	n     int

	shed bool
	hold time.Time
}

func newCPUFiller(slots, max int, now time.Time) *cpuFiller {
	return &cpuFiller{slots: min(slots, max), max: max, since: now}
}

func (f *cpuFiller) restart(now time.Time) {
	f.since, f.busy, f.n = now, 0, 0
}

// next takes the share of CPU time busy since the last call, the slots held and
// the most slots memory holds, and returns how many slots to run with. Only
// samples with every slot held count: until then the last resize has not taken
// effect, or there is too little work to tell.
func (f *cpuFiller) next(now time.Time, busy float64, held, memCap int) int {
	if held != f.slots {
		f.restart(now)
		return f.slots
	}
	f.busy += busy
	f.n++
	if f.n < 3 || now.Sub(f.since) < fillWindow {
		return f.slots
	}
	full := f.busy/float64(f.n) >= fillFull
	switch {
	case !full && f.shed:
		// The memory cap does not apply: this many fit before, and a Go heap
		// rarely hands a finished job's memory back.
		f.slots++
		f.shed = false
		f.hold = now.Add(fillHold)
	case !full:
		f.slots = max(f.slots, min(f.slots+1, f.max, memCap))
	case f.slots > 1 && !now.Before(f.hold):
		f.slots--
		f.shed = true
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

// fillCPU resizes the worker's slots to keep its CPUs full, at most max, until
// ctx ends.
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
		want := f.next(now, busy, u.held, fillMemCap(u.held, uint64Of(mem[0])))
		if want != u.total {
			n.slots.resize(want)
			n.log.Debug("wings: worker resized to fill its CPUs", "slots", want, "was", u.total, "busy", math.Round(busy*100)/100)
		}
	}
}
