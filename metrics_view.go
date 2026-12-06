package wings

import (
	"net/http"
	"slices"
	"time"
)

// since returns the histogram of what p recorded after prev, an earlier
// collection of the same histogram.
func (p metricPoint) since(prev metricPoint) metricPoint {
	d := metricPoint{Name: p.Name, Attrs: p.Attrs, Count: p.Count - min(prev.Count, p.Count),
		Sum: p.Sum - prev.Sum, Over: p.Over - min(prev.Over, p.Over)}
	for i, le := range p.Le {
		c := p.Counts[i]
		if j := slices.Index(prev.Le, le); j >= 0 {
			c -= min(prev.Counts[j], c)
		}
		if c > 0 {
			d.Le = append(d.Le, le)
			d.Counts = append(d.Counts, c)
		}
	}
	return d
}

// quantile estimates the q-quantile of a histogram as the upper bound of the
// bucket it falls in; above the last bound, that bound. Zero when empty.
func (p metricPoint) quantile(q float64) float64 {
	if p.Count == 0 {
		return 0
	}
	rank := q * float64(p.Count)
	var seen uint64
	for i, c := range p.Counts {
		seen += c
		if float64(seen) >= rank {
			return p.Le[i]
		}
	}
	if len(p.Le) > 0 {
		return p.Le[len(p.Le)-1]
	}
	return 0
}

// workerMetricsView is what the dashboard shows of a worker's metrics: its
// slot queue now, and rates and quantiles over the last collection interval.
type workerMetricsView struct {
	At time.Time `json:"at"`
	// Queued threads were dispatched and have not started; Ready ones resume
	// from a wait. Both wait for a slot, the longest for OldestWait seconds.
	Queued     int     `json:"queued"`
	Ready      int     `json:"ready"`
	OldestWait float64 `json:"oldestWait"`
	// SlotTakes is slots taken per second; SlotWait how long, in seconds, a
	// thread starting waited for one, and ResumeWait one resuming from a wait.
	SlotTakes  float64     `json:"slotTakes"`
	SlotWait   waitSummary `json:"slotWait"`
	ResumeWait waitSummary `json:"resumeWait"`
	// SchedP99 is how long a runnable goroutine waited for a CPU, in seconds:
	// high when the process has more to run than cores.
	SchedP99 float64 `json:"schedP99"`
	// GCShare is the share of the process's CPU spent on garbage collection.
	GCShare   float64 `json:"gcShare"`
	AllocRate float64 `json:"allocRate"`
	// The worker's own broker: transactions committed and aborted per second,
	// their p95 lifetime, bytes appended and records read per second, and the
	// transactions open now.
	TxRate      float64 `json:"txRate"`
	TxAbortRate float64 `json:"txAbortRate"`
	TxP95       float64 `json:"txP95"`
	AppendRate  float64 `json:"appendRate"`
	ReadRate    float64 `json:"readRate"`
	OpenTx      int     `json:"openTx"`
	BelowFloor  int     `json:"belowFloor,omitempty"`
	// Trends are the rates above over each of trendWindows.
	Trends *workerTrends `json:"trends,omitempty"`
}

// workerTrends are a worker's rates as trends.
type workerTrends struct {
	SlotTakes   trend `json:"slotTakes"`
	AllocRate   trend `json:"allocRate"`
	TxRate      trend `json:"txRate"`
	TxAbortRate trend `json:"txAbortRate"`
	AppendRate  trend `json:"appendRate"`
	ReadRate    trend `json:"readRate"`
	seen        time.Duration
}

// add folds in the rates of a collection interval dt long.
func (t *workerTrends) add(v *workerMetricsView, dt time.Duration) {
	t.SlotTakes.add(v.SlotTakes, dt)
	t.AllocRate.add(v.AllocRate, dt)
	t.TxRate.add(v.TxRate, dt)
	t.TxAbortRate.add(v.TxAbortRate, dt)
	t.AppendRate.add(v.AppendRate, dt)
	t.ReadRate.add(v.ReadRate, dt)
	t.seen += dt
}

func (t workerTrends) over() workerTrends {
	return workerTrends{
		SlotTakes: t.SlotTakes.over(t.seen), AllocRate: t.AllocRate.over(t.seen),
		TxRate: t.TxRate.over(t.seen), TxAbortRate: t.TxAbortRate.over(t.seen),
		AppendRate: t.AppendRate.over(t.seen), ReadRate: t.ReadRate.over(t.seen), seen: t.seen,
	}
}

func viewMetrics(cur, prev *metricsBatch) *workerMetricsView {
	if cur == nil {
		return nil
	}
	v := &workerMetricsView{
		At:         cur.At,
		Queued:     int(cur.total(metricSlotsQueued)),
		Ready:      int(cur.total(metricSlotsReady)),
		OldestWait: cur.total(metricSlotOldest),
		OpenTx:     int(cur.total(metricDSOpenTx)),
		BelowFloor: int(cur.total(metricDSBelow)),
	}
	if prev == nil {
		return v
	}
	secs := cur.At.Sub(prev.At).Seconds()
	if secs <= 0 {
		return v
	}
	rate := func(name string) float64 { return max(0, cur.total(name)-prev.total(name)) / secs }
	hist := func(name string, attrs ...string) metricPoint {
		c, _ := cur.point(name, attrs...)
		p, _ := prev.point(name, attrs...)
		return c.since(p)
	}
	start, resume := hist(metricSlotWait, "for", "start"), hist(metricSlotWait, "for", "resume")
	v.SlotTakes = float64(start.Count+resume.Count) / secs
	v.SlotWait, v.ResumeWait = summarizeHistogram(start), summarizeHistogram(resume)
	v.SchedP99 = hist(metricSchedule).quantile(0.99)
	if cpu := rate(metricProcessCPU); cpu > 0 {
		v.GCShare = min(1, rate(metricGCCPU)/cpu)
	}
	v.AllocRate = rate(metricAllocated)
	v.TxRate, v.TxAbortRate = rate(metricDSTxCommit), rate(metricDSTxAbort)
	v.TxP95 = hist(metricDSTxTime).quantile(0.95)
	v.AppendRate, v.ReadRate = rate(metricDSAppend), rate(metricDSRead)
	return v
}

// onWorkerMetrics keeps a worker's latest collection, and the one before it to
// take rates against, and folds those rates into its trends.
func (c *Cluster) onWorkerMetrics(w *workerConn, b *metricsBatch) {
	c.mu.Lock()
	if prev := w.metrics; prev != nil {
		if dt := b.At.Sub(prev.At); dt > 0 {
			w.trends.add(viewMetrics(b, prev), dt)
		}
	}
	w.prevMetrics, w.metrics = w.metrics, b
	c.mu.Unlock()
}

// viewWorkerMetrics is viewMetrics of w's latest collections with its trends.
// Call with Cluster.mu.
func viewWorkerMetrics(w *workerConn) *workerMetricsView {
	v := viewMetrics(w.metrics, w.prevMetrics)
	if v != nil && w.trends.seen > 0 {
		t := w.trends.over()
		v.Trends = &t
	}
	return v
}

// handleMetrics answers a worker's latest collection of metrics as it sent it,
// for the worker named by the "worker" query parameter.
func (c *Cluster) handleMetrics(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("worker")
	c.mu.Lock()
	var b *metricsBatch
	for _, wk := range c.workers {
		if wk.id == id {
			b = wk.metrics
		}
	}
	c.mu.Unlock()
	if b == nil {
		http.Error(w, "no metrics from that worker", http.StatusNotFound)
		return
	}
	writeJSON(w, b)
}
