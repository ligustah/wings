package wings

import (
	"context"
	"math"
	"os"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"time"
)

const (
	// fillWindow is how long a worker filling its CPUs watches them at one size,
	// all its slots held, before it resizes.
	fillWindow = 15 * time.Second
	// fillFull is the busy share from which a machine's CPUs count as full.
	fillFull = 0.97
	// fillOver is the load average per CPU past which a worker has threads to
	// spare for another.
	fillOver = 1.2
	// fillLoadLag is how long the load average takes to follow a resize.
	fillLoadLag = time.Minute
	// fillGrowing is how long after its last resize, or after it last had a slot
	// to spare, a worker may still be taken to have slots to add, should it never
	// see them all held for long enough to tell.
	fillGrowing = 2 * time.Minute
	// fillHold is how long a worker keeps its size after giving up a slot left
	// its CPUs short of full.
	fillHold = 10 * time.Minute
	// fillReserve is the share of its machine's memory a worker leaves free when
	// it adds jobs.
	fillReserve = 0.1
)

// cpuFiller decides how many slots a worker runs to keep its CPUs full: with
// every slot held it adds one while they are not. It gives none up by itself,
// only says when it could: that helps only if another worker has room.
type cpuFiller struct {
	slots, max int
	// spare is set while the worker would stay full with a slot fewer.
	spare bool
	// settled is set once the worker was seen full, or able to grow no more, at
	// this size.
	settled bool

	since time.Time
	busy  float64
	n     int

	// resized is when the size last changed, or the worker last had a slot free
	// and nothing waiting for one.
	resized time.Time
	shed    bool
	hold    time.Time
}

func newCPUFiller(slots, max int, now time.Time) *cpuFiller {
	return &cpuFiller{slots: min(slots, max), max: max, since: now, resized: now}
}

func (f *cpuFiller) restart(now time.Time) {
	f.since, f.busy, f.n = now, 0, 0
}

// next takes the share of CPU time busy since the last call, the load average
// per CPU (zero if unknown), the slots held and the most slots memory holds, and
// returns how many slots to run with. Only samples with every slot held count:
// until then the last resize has not taken effect, or there is too little work
// to tell.
func (f *cpuFiller) next(now time.Time, busy, load float64, held, memCap int) int {
	if held != f.slots {
		f.spare = false
		f.restart(now)
		return f.slots
	}
	f.busy += busy
	f.n++
	if f.n < 3 || now.Sub(f.since) < fillWindow {
		return f.slots
	}
	full := f.busy/float64(f.n) >= fillFull
	f.restart(now)
	f.settled = true
	f.spare = full && f.slots > 1 && !now.Before(f.hold) && now.Sub(f.resized) >= fillLoadLag &&
		load > fillOver && load*float64(f.slots-1)/float64(f.slots) >= 1
	if full {
		return f.slots
	}
	want := f.slots + 1
	if f.shed {
		// The memory cap does not apply: this many fit before, and a Go heap
		// rarely hands a finished job's memory back.
		f.shed = false
		f.hold = now.Add(fillHold)
	} else {
		want = max(f.slots, min(want, f.max, memCap))
	}
	if want != f.slots {
		f.slots, f.resized, f.settled = want, now, false
	}
	return f.slots
}

// most is how many slots the worker may yet grow to: its size, once settled.
func (f *cpuFiller) most(now time.Time, memCap int) int {
	if f.settled || now.Sub(f.resized) >= fillGrowing {
		return f.slots
	}
	return max(f.slots, min(f.max, memCap))
}

// giveUp takes n slots away, for threads moved to another worker.
func (f *cpuFiller) giveUp(now time.Time, n int) int {
	f.slots = max(1, f.slots-n)
	f.shed, f.spare, f.resized = true, false, now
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
	resize := func(slots int) {
		n.slots.resize(slots)
		if loadAverage() > 0 {
			runtime.GOMAXPROCS(fillProcs(n.cpus, slots))
		}
	}
	resize(f.slots)
	meter := newCPUMeter()
	mem := []metrics.Sample{{Name: "/memory/classes/total:bytes"}}
	t := time.NewTicker(workerStatsInterval)
	defer t.Stop()
	for {
		was := f.slots
		select {
		case <-ctx.Done():
			return
		case k := <-n.giveUpSlots:
			f.giveUp(time.Now(), k)
		case now := <-t.C:
			busy, ok := meter.read()
			if !ok {
				continue
			}
			metrics.Read(mem)
			u := n.slots.usage(now)
			held := u.held
			if held < f.slots && u.queued+u.ready == 0 {
				f.resized = now
			}
			memCap := fillMemCap(held, uint64Of(mem[0]))
			f.next(now, busy, loadAverage()/float64(runtime.NumCPU()), held, memCap)
			n.maxSlots.Store(int64(f.most(now, memCap)))
		}
		n.spare.Store(f.spare)
		if f.slots != was {
			resize(f.slots)
			n.log.Debug("wings: worker resized to fill its CPUs", "slots", f.slots, "was", was)
		}
	}
}

// fillProcs is the GOMAXPROCS of a worker filling its CPUs. The load average
// counts OS threads, and Go runs no more of them than GOMAXPROCS: at the number
// of CPUs, work past what they can do would never show.
func fillProcs(cpus, slots int) int { return max(cpus, slots) + 2 }

// parseLoadAverage reads the one-minute load average from /proc/loadavg's text,
// zero if it cannot.
func parseLoadAverage(s string) float64 {
	one, _, _ := strings.Cut(s, " ")
	v, err := strconv.ParseFloat(one, 64)
	if err != nil {
		return 0
	}
	return v
}

// loadAverage is the machine's one-minute load average, zero where it has none.
func loadAverage() float64 {
	b, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return 0
	}
	return parseLoadAverage(string(b))
}
