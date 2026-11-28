package wings

import (
	"context"
	"runtime"
	"runtime/metrics"
	"time"
)

// workerStatsInterval is the time between a worker process's resource reports.
const workerStatsInterval = 5 * time.Second

// workerStats is a worker process's own resource use, for the UI. CPU counts
// only the Go process: a subprocess a job starts is not in it.
type workerStats struct {
	At time.Time `json:"at"`
	// Slots is how many threads the worker runs at once; Held how many hold a
	// slot now and Waiting how many are ready but waiting for one.
	Slots   int `json:"slots"`
	Held    int `json:"held"`
	Waiting int `json:"waiting"`
	// CPUs is what the process may use (GOMAXPROCS); CPU how many of them it
	// kept busy, on average, since the last report.
	CPUs       int     `json:"cpus"`
	CPU        float64 `json:"cpu"`
	HeapMB     float64 `json:"heapMB"`
	MappedMB   float64 `json:"mappedMB"`
	Goroutines int     `json:"goroutines"`
}

var workerStatMetrics = []string{
	"/cpu/classes/total:cpu-seconds",
	"/cpu/classes/idle:cpu-seconds",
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
	cpu := func() (total, idle float64) {
		metrics.Read(samples)
		return float64Of(samples[0]), float64Of(samples[1])
	}
	prevTotal, prevIdle := cpu()
	prevAt := time.Now()

	t := time.NewTicker(workerStatsInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			total, idle := cpu()
			st := workerStats{
				At:         now,
				Slots:      n.concurrency,
				CPUs:       runtime.GOMAXPROCS(0),
				HeapMB:     float64(uint64Of(samples[2])) / (1 << 20),
				MappedMB:   float64(uint64Of(samples[3])) / (1 << 20),
				Goroutines: int(uint64Of(samples[4])),
			}
			st.Held, st.Waiting = n.slots.usage(n.concurrency)
			if wall := now.Sub(prevAt).Seconds(); wall > 0 {
				st.CPU = max(0, (total-prevTotal)-(idle-prevIdle)) / wall
			}
			prevTotal, prevIdle, prevAt = total, idle, now
			if err := n.sendBeat(ctx, beatEnvelope{Stats: &st}); err != nil {
				n.log.Debug("wings: could not report resource use", "err", err)
			}
		}
	}
}

func float64Of(s metrics.Sample) float64 {
	if s.Value.Kind() == metrics.KindFloat64 {
		return s.Value.Float64()
	}
	return 0
}

func uint64Of(s metrics.Sample) uint64 {
	if s.Value.Kind() == metrics.KindUint64 {
		return s.Value.Uint64()
	}
	return 0
}
