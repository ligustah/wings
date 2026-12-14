package wings

import (
	"testing"
	"time"
)

func TestStreamMetricsRatesGroupsAndForgets(t *testing.T) {
	m := newStreamMetrics()
	t0 := time.Now()
	m.IncrAppendBytes("wings.history.r.main_0", 100)
	m.IncrAppendRecords("wings.history.r.main_0", 1)
	m.IncrAppendBytes("wings.history.r.main_1", 50)
	m.SetHW("wings.history.r.main_0", 7)
	m.IncrTxCommit()
	m.sample(t0)

	m.IncrAppendBytes("wings.history.r.main_0", 2000)
	m.IncrAppendBytes("flow.thread.r.main", 10)
	m.IncrTxCommit()
	m.IncrTxCommit()
	m.sample(t0.Add(2 * time.Second))

	v := m.view()
	if v.Count != 3 || v.TxCommit != 3 || !v.TxRate.near(trend{1, 1, 1}) {
		t.Fatalf("count %d commits %d rate %v", v.Count, v.TxCommit, v.TxRate)
	}
	if top := v.Top["wings.history.r.main_0"]; !top.Rate.AppendBytes.near(trend{1000, 1000, 1000}) || top.Totals.HW != 7 {
		t.Errorf("main_0 is %+v, want it writing 1000 B/s at hw 7", top)
	}
	if g := v.Groups["wings.history"]; g == nil || g.Streams != 2 || g.Totals.AppendBytes != 2150 {
		t.Errorf("wings.history is %+v, want both histories' 2150 bytes", g)
	}

	if got := streamGroup("wings.coordinator/0"); got != "wings.coordinator" {
		t.Errorf("group of a partitioned name %q", got)
	}

	m.ForgetStream("wings.history.r.main_1")
	if m.view().Count != 2 {
		t.Error("a forgotten stream is still listed")
	}
}
