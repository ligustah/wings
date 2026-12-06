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
	if v.Top[0].Name != "wings.history.r.main_0" || !v.Top[0].Rate.AppendBytes.near(trend{1000, 1000, 1000}) || v.Top[0].Totals.HW != 7 {
		t.Errorf("busiest %+v, want main_0 writing 1000 B/s at hw 7", v.Top[0])
	}
	if v.Groups[0].Group != "wings.history" || v.Groups[0].Streams != 2 || v.Groups[0].Totals.AppendBytes != 2150 {
		t.Errorf("first group %+v, want wings.history with both histories' 2150 bytes", v.Groups[0])
	}

	if got := streamGroup("wings.coordinator/0"); got != "wings.coordinator" {
		t.Errorf("group of a partitioned name %q", got)
	}

	m.ForgetStream("wings.history.r.main_1")
	if m.view().Count != 2 {
		t.Error("a forgotten stream is still listed")
	}
}
