package wings

import (
	"math"
	"slices"
	"time"
)

const (
	// adviceWindow is how much of a worker's recent reports the concurrency
	// advice judges by; adviceMinReports how many crowded ones it needs first.
	adviceWindow     = 5 * time.Minute
	adviceMinReports = 12
	// adviceEvery bounds how often the coordinator logs the advice.
	adviceEvery = 15 * time.Minute
	// saturatedShare is the share of its CPUs a worker must keep busy to count
	// as saturated.
	saturatedShare = 0.9
)

// concurrencyAdvice says a worker has more slots than its CPUs can use: with
// more threads running than it has cores, the CPUs stayed saturated, so the
// extra slots only share the same cores, slowing every thread on them.
type concurrencyAdvice struct {
	Slots int `json:"slots"`
	CPUs  int `json:"cpus"`
	// Saturated is the share of the reports with more threads running than
	// cores in which the CPUs were saturated.
	Saturated float64 `json:"saturated"`
	// PerThread is the cores one running thread kept busy when the CPUs were
	// not saturated; 0 when they always were.
	PerThread float64 `json:"perThread,omitempty"`
	// Suggested is the concurrency that would keep the CPUs busy.
	Suggested int `json:"suggested"`
}

// adviseConcurrency judges a worker's reports, oldest first; nil when its
// concurrency is not too high, or there is not yet enough to tell.
func adviseConcurrency(reps []workerStats) *concurrencyAdvice {
	var crowded, saturated int
	var perThread []float64
	var last workerStats
	for _, r := range reps {
		if r.CPUs <= 0 || r.Held <= 0 || r.CPU <= 0 {
			continue
		}
		last = r
		busy := r.CPU >= saturatedShare*float64(r.CPUs)
		if r.Held > r.CPUs {
			crowded++
			if busy {
				saturated++
			}
		}
		if !busy {
			perThread = append(perThread, r.CPU/float64(r.Held))
		}
	}
	if last.Slots <= last.CPUs || crowded < adviceMinReports || float64(saturated) < 0.8*float64(crowded) {
		return nil
	}
	a := &concurrencyAdvice{
		Slots: last.Slots, CPUs: last.CPUs,
		Saturated: float64(saturated) / float64(crowded),
		Suggested: last.CPUs,
	}
	if len(perThread) > 0 {
		slices.Sort(perThread)
		a.PerThread = perThread[len(perThread)/2]
		a.Suggested = int(math.Ceil(float64(last.CPUs) / a.PerThread))
	}
	a.Suggested = max(1, a.Suggested)
	if a.Suggested >= a.Slots {
		return nil
	}
	return a
}

// keepReport adds a worker's report to its window and judges its concurrency
// again. Call with mu held.
func (c *Cluster) keepReport(w *workerConn, st workerStats) {
	w.reports = append(w.reports, st)
	i := 0
	for i < len(w.reports) && w.reports[i].At.Before(st.At.Add(-adviceWindow)) {
		i++
	}
	if i > 0 {
		w.reports = slices.Clone(w.reports[i:])
	}
	if c.cfg.FillCPU && c.cfg.Concurrency == 0 {
		return
	}
	w.advice = adviseConcurrency(w.reports)
	if w.advice == nil || (!c.advisedAt.IsZero() && time.Since(c.advisedAt) < adviceEvery) {
		return
	}
	c.advisedAt = time.Now()
	a := w.advice
	c.log.Warn("wings: -concurrency looks too high for this work: with more threads running than cores, the CPUs stayed saturated, so the extra slots only slow every thread down",
		"worker", w.id, "concurrency", a.Slots, "cpus", a.CPUs,
		"saturated", math.Round(a.Saturated*100)/100, "suggested", a.Suggested)
}
