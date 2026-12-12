package wings

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

// reports makes n worker reports 5s apart, each running held threads on
// cpus cores and keeping cpu of them busy.
func reports(n, slots, cpus, held int, cpu float64) []workerStats {
	at := time.Now()
	out := make([]workerStats, n)
	for i := range out {
		out[i] = workerStats{At: at.Add(time.Duration(i) * workerStatsInterval), Slots: slots, CPUs: cpus, Held: held, CPU: cpu}
	}
	return out
}

func TestAdviseConcurrency(t *testing.T) {
	for _, tc := range []struct {
		name string
		reps []workerStats
		want int // suggested; 0 for no advice
	}{
		{"cpu-bound and oversubscribed", reports(20, 16, 8, 16, 7.9), 8},
		{"two cores a thread when uncrowded", append(reports(6, 16, 8, 2, 4), reports(20, 16, 8, 16, 7.9)...), 4},
		{"waits a lot, so never saturates", reports(30, 32, 8, 32, 5), 0},
		{"no more slots than cores", reports(30, 8, 8, 8, 8), 0},
		{"too soon to tell", reports(5, 16, 8, 16, 8), 0},
		{"a quarter core a thread: room for more", append(reports(6, 16, 8, 8, 2), reports(20, 16, 8, 16, 7.9)...), 0},
	} {
		a := adviseConcurrency(tc.reps)
		got := 0
		if a != nil {
			got = a.Suggested
		}
		if got != tc.want {
			t.Errorf("%s: suggested %d, want %d (%+v)", tc.name, got, tc.want, a)
		}
	}
}

// THE POINT: a worker whose concurrency is too high for the work is said so to
// the developer, once rather than on every report, with what to set instead.
func TestTooHighAConcurrencyIsReported(t *testing.T) {
	logs := &syncLog{}
	c := &Cluster{log: slog.New(slog.NewTextHandler(logs, nil))}
	w := &workerConn{id: "w1"}
	for _, r := range reports(40, 16, 8, 16, 7.9) {
		c.keepReport(w, r)
	}
	if w.advice == nil || w.advice.Suggested != 8 {
		t.Fatalf("advice = %+v, want a suggestion of 8", w.advice)
	}
	if n := strings.Count(logs.String(), "-concurrency looks too high"); n != 1 {
		t.Fatalf("warned %d times, want once:\n%s", n, logs.String())
	}
	if !strings.Contains(logs.String(), "suggested=8") {
		t.Fatalf("the warning does not say what to set:\n%s", logs.String())
	}
	filling := &Cluster{cfg: Config{FillCPU: true}, log: slog.New(slog.DiscardHandler)}
	w2 := &workerConn{id: "w2"}
	for _, r := range reports(40, 16, 8, 16, 7.9) {
		filling.keepReport(w2, r)
	}
	if w2.advice != nil {
		t.Errorf("advised %+v for a worker that sizes itself", w2.advice)
	}
	if len(w.reports) > int(adviceWindow/workerStatsInterval)+1 {
		t.Fatalf("kept %d reports, more than the window holds", len(w.reports))
	}
}
