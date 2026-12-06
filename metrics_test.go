package wings

import (
	"context"
	"log/slog"
	"runtime"
	"testing"
	"time"

	"github.com/ligustah/durable_streams/dsclient"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func collect(t *testing.T, r *sdkmetric.ManualReader, at time.Time) *metricsBatch {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := r.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	return flattenMetrics(&rm, at)
}

// THE POINT: a worker's broker reports its streams by group, so a worker
// holding thousands of short-lived streams ships a handful of series, and the
// RPCs it serves are counted too.
func TestAWorkersBrokerReportsByStreamGroup(t *testing.T) {
	r := sdkmetric.NewManualReader()
	b, err := startServedBroker(t.TempDir(), "127.0.0.1:0", slog.New(slog.DiscardHandler),
		sdkmetric.NewMeterProvider(sdkmetric.WithReader(r)))
	if err != nil {
		t.Fatal(err)
	}
	defer b.close()
	backend, err := dialWorker(b.addr())
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	client := dsclient.Wrap(backend)

	for i, name := range []string{"wings.beats.a", "wings.beats.b", "wings.results.a"} {
		if err := createStream(t.Context(), client, name); err != nil {
			t.Fatal(err)
		}
		st, err := client.OpenStream[beatEnvelope](name)
		if err != nil {
			t.Fatal(err)
		}
		for range i + 1 {
			if _, err := st.Append(t.Context(), []beatEnvelope{{Job: "j"}}); err != nil {
				t.Fatal(err)
			}
		}
	}

	batch := collect(t, r, time.Now())
	if p, ok := batch.point(metricDSAppendRec, "group", "wings.beats"); !ok || p.Value != 3 {
		t.Fatalf("wings.beats appended %v records (found %v); want 3 across its two streams", p.Value, ok)
	}
	if p, ok := batch.point(metricDSAppendRec, "group", "wings.results"); !ok || p.Value != 3 {
		t.Fatalf("wings.results appended %v records (found %v); want 3", p.Value, ok)
	}
	for _, p := range batch.Points {
		if _, ok := p.Attrs["stream"]; ok {
			t.Fatalf("%s carries a per-stream attribute: %v", p.Name, p.Attrs)
		}
	}
	if batch.total("durable_streams.rpc.requests") == 0 {
		t.Fatal("the broker's RPCs were not counted")
	}
}

// THE POINT: the dashboard's slot-wait quantiles are of the last interval
// only, not of every wait since the worker started.
func TestSlotWaitQuantilesAreOfTheLastInterval(t *testing.T) {
	r := sdkmetric.NewManualReader()
	hist, err := sdkmetric.NewMeterProvider(sdkmetric.WithReader(r)).Meter("wings").
		Float64Histogram(metricSlotWait, metric.WithExplicitBucketBoundaries(waitBuckets...))
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Now()
	for range 100 {
		hist.Record(t.Context(), 0.0005, slotFor(false))
	}
	first := collect(t, r, t0)
	for range 10 {
		hist.Record(t.Context(), 20, slotFor(false))
	}
	for range 5 {
		hist.Record(t.Context(), 0.2, slotFor(true))
	}
	second := collect(t, r, t0.Add(5*time.Second))

	v := viewMetrics(second, first)
	if v.SlotWait.P50 != 20 || v.SlotTakes != 3 {
		t.Fatalf("start p50 %v, %v takes/s; want 20 (the 20s waits' bucket) at 3/s", v.SlotWait.P50, v.SlotTakes)
	}
	if v.ResumeWait.P50 != 0.25 || v.ResumeWait.N != 5 {
		t.Fatalf("resume wait %+v; want 5 in the 250ms bucket", v.ResumeWait)
	}
	if v := viewMetrics(first, nil); v.SlotTakes != 0 {
		t.Fatalf("a first collection has no interval, yet %v takes/s", v.SlotTakes)
	}
}

// THE POINT: a worker process's metrics reach the coordinator through its beat
// stream: its slots, the Go runtime's, and its broker's.
func TestWorkerProcessMetricsReachTheCoordinator(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 1, Concurrency: 1})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		d := make([]time.Duration, 30)
		for i := range d {
			d[i] = 500 * time.Millisecond
		}
		_, _ = mapOn(ctx, c, slow, d)
	}()

	var view *workerMetricsView
	var batch *metricsBatch
	ok := eventually(t, 30*time.Second, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if len(c.workers) == 0 {
			return false
		}
		w := c.workers[0]
		batch, view = w.metrics, viewWorkerMetrics(w)
		return view != nil && view.AppendRate > 0 && view.SlotTakes > 0 && view.Trends != nil && view.Trends.AppendRate[2] > 0
	})
	if !ok {
		t.Fatalf("no interval with appends and slots taken; latest %+v", view)
	}
	if got := batch.total(metricSlots); got != 1 {
		t.Fatalf("%s = %v; want the worker's concurrency, 1", metricSlots, got)
	}
	if _, ok := batch.point("go.goroutine.count"); !ok {
		t.Fatal("no Go runtime metrics in the batch")
	}
	if _, ok := batch.point(metricSchedule); !ok {
		t.Fatal("no scheduler latency histogram in the batch")
	}
}

// THE POINT: each collection reads the Go runtime afresh, so two collections
// in quick succession do not report the same values and a rate of zero.
func TestEachCollectionReadsTheRuntimeAfresh(t *testing.T) {
	m, err := newWorkerMetrics(time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer m.shutdown(context.Background())
	var batches []*metricsBatch
	send := func(_ context.Context, b *metricsBatch) error {
		batches = append(batches, b)
		return nil
	}
	m.exporter.send.Store(&send)

	var sink [][]byte
	for range 2 {
		for range 1000 {
			sink = append(sink, make([]byte, 1024))
		}
		runtime.GC()
		if err := m.provider.ForceFlush(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	_ = sink
	if len(batches) != 2 {
		t.Fatalf("%d collections; want 2", len(batches))
	}
	if a, b := batches[0].total(metricAllocated), batches[1].total(metricAllocated); b <= a {
		t.Fatalf("%s went from %v to %v across a megabyte allocated", metricAllocated, a, b)
	}
}
