package wings

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"
)

// THE POINT: a worker handed more started jobs than it has slots, as the first
// worker up is when a run starts short, runs only its slots' worth; the rest
// count as waiting there, so utilization never reads above 100%.
func TestSchedSampleCountsNoMoreRunningThanAWorkerHasSlots(t *testing.T) {
	first := &workerConn{id: "first", stats: &workerStats{Slots: 4}}
	now := time.Now()
	c := &Cluster{workers: []*workerConn{first}, pending: map[string]*pendingJob{}}
	for i := range 6 {
		c.pending[fmt.Sprint(i)] = &pendingJob{job: jobEnvelope{Func: "f"}, worker: first, placed: true, started: now}
	}
	sm := c.schedSample(now)
	if sm.Total.Running != 4 || sm.Total.Queued != 2 {
		t.Fatalf("totals %+v, want 4 running and 2 waiting for a slot", sm.Total)
	}
	if wc := sm.Workers["first"]; wc.Running != 4 || wc.Queued != 2 {
		t.Fatalf("worker counts %+v, want 4 running and 2 waiting for a slot", wc.schedCounts)
	}
}

func TestSchedSampleCountsSlotsAndMisplacedWork(t *testing.T) {
	full, spare := &workerConn{id: "full"}, &workerConn{id: "spare"}
	now := time.Now()
	c := &Cluster{
		cfg:     Config{Concurrency: 2},
		workers: []*workerConn{full, spare},
		pending: map[string]*pendingJob{
			"a": {job: jobEnvelope{Func: "f"}, worker: full, placed: true, started: now},
			"b": {job: jobEnvelope{Func: "f"}, worker: full, placed: true, started: now},
			"c": {job: jobEnvelope{Func: "f"}, worker: full, placed: true},
			"d": {job: jobEnvelope{}, worker: spare, placed: true, started: now, blocked: true},
			"e": {job: jobEnvelope{Func: "f"}},
		},
	}
	sm := c.schedSample(now)
	if sm.Slots != 4 || sm.Total != (schedCounts{Running: 2, Blocked: 1, Queued: 1, Unplaced: 1}) {
		t.Fatalf("sample slots %d totals %+v", sm.Slots, sm.Total)
	}
	if sm.Misplace != 1 {
		t.Errorf("misplaced %d, want 1: one queued on the full worker while the other has slots free", sm.Misplace)
	}
	if got := sm.Funcs[runCode]; got.Blocked != 1 {
		t.Errorf("run code counts %+v, want the blocked thread under %q", got, runCode)
	}

	s := newSchedStats()
	s.add(sm)
	s.add(c.schedSample(now.Add(schedInterval)))
	s.started(3 * time.Second)
	s.finished("f", 10*time.Second)
	v := s.view()
	if len(v.Series) != 2 || v.Waits.N != 1 || v.Waits.P50MS != 3000 {
		t.Fatalf("view series %d waits %+v", len(v.Series), v.Waits)
	}
	if w := v.Workers["full"]; w.Utilization == nil || *w.Utilization != 1 || w.Idle != 0 {
		t.Errorf("full worker %+v, want fully used and never idle", w)
	}
	if w := v.Workers["spare"]; w.Utilization == nil || *w.Utilization != 0 || w.Idle != 1 {
		t.Errorf("spare worker %+v, want unused and idle (its one thread is blocked)", w)
	}
}

func TestSchedRingStaysBounded(t *testing.T) {
	s := newSchedStats()
	t0 := time.Now()
	for i := range schedSamples + 10 {
		s.add(schedSample{At: t0.Add(time.Duration(i) * time.Second)})
	}
	v := s.view()
	if len(v.Series) != schedSamples {
		t.Fatalf("%d samples kept, want %d", len(v.Series), schedSamples)
	}
	if first := slices.Min(slices.Collect(maps.Keys(v.Series))); first != t0.Add(10*time.Second).UnixMilli() {
		t.Errorf("the oldest sample is from %d, want the oldest ten gone", first)
	}
	for range schedDurCap + 5 {
		s.started(time.Second)
	}
	if len(s.waits.vals) != schedDurCap || s.waits.n != schedDurCap+5 {
		t.Errorf("waits kept %d of %d", len(s.waits.vals), s.waits.n)
	}
}

// A worker sizing itself gives slots up; what it ran on the ones it had counts
// against those.
func TestUtilizationIsOfTheSlotsThereWere(t *testing.T) {
	s := newSchedStats()
	t0 := time.Now()
	for i, slots := range []int{8, 8, 4} {
		s.add(schedSample{At: t0.Add(time.Duration(i) * time.Second),
			Workers: map[string]workerCount{"w": {schedCounts: schedCounts{Running: slots}, slots: slots}}})
	}
	if u := s.view().Workers["w"].Utilization; u == nil || *u != 1 {
		t.Fatalf("utilization %v of a worker always full, want 1", u)
	}
}

func TestSchedResourcesAgeOut(t *testing.T) {
	s := newSchedStats()
	t0 := time.Now()
	s.resources("gone", workerStats{At: t0})
	s.resources("kept", workerStats{At: t0.Add(schedWindow / 2)})
	s.resources("kept", workerStats{At: t0.Add(schedWindow + time.Second)})
	if _, ok := s.res["gone"]; ok {
		t.Error("a worker with no report in the window is still held")
	}
	if got := len(s.res["kept"]); got != 2 {
		t.Errorf("kept worker holds %d reports, want both still in the window", got)
	}
}

func TestSchedSampleUsesReportedSlots(t *testing.T) {
	w := &workerConn{id: "w", stats: &workerStats{Slots: 6}}
	c := &Cluster{workers: []*workerConn{w}, pending: map[string]*pendingJob{}}
	if sm := c.schedSample(time.Now()); sm.Slots != 6 {
		t.Errorf("slots %d, want the 6 the worker reported when Concurrency is unset", sm.Slots)
	}
}
