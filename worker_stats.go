package wings

import (
	"context"
	"runtime/metrics"
	"time"
)

// workerStatsInterval is the time between a worker process's resource reports.
const workerStatsInterval = 5 * time.Second

// workerStats is a worker process's own resource use, for the UI. CPU counts
// only the worker process: a subprocess a job starts is not in it.
type workerStats struct {
	At time.Time `json:"at"`
	// Slots is how many threads the worker runs at once; Held how many hold a
	// slot now and Waiting how many are ready but waiting for one.
	Slots   int `json:"slots"`
	Held    int `json:"held"`
	Waiting int `json:"waiting"`
	// MaxSlots is how many slots a worker sizing itself may yet grow to.
	MaxSlots int `json:"maxSlots,omitempty"`
	// CPUs is what the process may use; CPU how many cores it kept busy, on
	// average, since the last report.
	CPUs int     `json:"cpus"`
	CPU  float64 `json:"cpu"`
	// Load is the machine's one-minute load average, zero where it has none.
	// Spare is set while a worker sizing itself would stay full with a slot fewer.
	Load  float64 `json:"load,omitempty"`
	Spare bool    `json:"spare,omitempty"`
	// Cores and MemoryGB are the machine's physical cores and GiB of memory.
	Cores      int     `json:"cores,omitempty"`
	MemoryGB   float64 `json:"memoryGB,omitempty"`
	HeapMB     float64 `json:"heapMB"`
	MappedMB   float64 `json:"mappedMB"`
	Goroutines int     `json:"goroutines"`
}

var workerStatMetrics = []string{
	"/memory/classes/heap/objects:bytes",
	"/memory/classes/total:bytes",
	"/sched/goroutines:goroutines",
}

// reportStats beats the worker's resource use every workerStatsInterval until
// ctx ends. Best-effort: a report that cannot be sent is skipped.
func (n *workerNode) reportStats(ctx context.Context) {
	samples := make([]metrics.Sample, len(workerStatMetrics))
	for i, name := range workerStatMetrics {
		samples[i].Name = name
	}
	prevCPU, _ := processCPU()
	prevAt := time.Now()

	t := time.NewTicker(workerStatsInterval)
	defer t.Stop()
	// The first report goes at once: it tells the coordinator how many slots
	// this worker has, which placement packs by.
	first := make(chan time.Time, 1)
	first <- time.Now()
	for {
		var now time.Time
		select {
		case <-ctx.Done():
			return
		case now = <-first:
		case now = <-t.C:
		}
		metrics.Read(samples)
		st := workerStats{
			At:         now,
			CPUs:       n.cpus,
			Load:       loadAverage(),
			Spare:      n.spare.Load(),
			MaxSlots:   int(n.maxSlots.Load()),
			Cores:      physicalCores(),
			MemoryGB:   machineMemoryGB(),
			HeapMB:     float64(uint64Of(samples[0])) / (1 << 20),
			MappedMB:   float64(uint64Of(samples[1])) / (1 << 20),
			Goroutines: int(uint64Of(samples[2])),
		}
		u := n.slots.usage(now)
		st.Slots, st.Held, st.Waiting = u.total, u.held, u.queued+u.ready
		// Under a second is too short to measure against the CPU clock's tick.
		if wall := now.Sub(prevAt); wall >= time.Second {
			if cpu, ok := processCPU(); ok {
				st.CPU = max(0, float64(cpu-prevCPU)/float64(wall))
				prevCPU, prevAt = cpu, now
			}
		}
		if err := n.sendBeat(ctx, beatEnvelope{Stats: &st}); err != nil {
			n.log.Debug("wings: could not report resource use", "err", err)
		}
	}
}

func uint64Of(s metrics.Sample) uint64 {
	if s.Value.Kind() == metrics.KindUint64 {
		return s.Value.Uint64()
	}
	return 0
}
