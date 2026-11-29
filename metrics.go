package wings

import (
	"context"
	rtmetrics "runtime/metrics"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	streams "github.com/ligustah/durable_streams"
)

// metricPoint is one data point of a worker's metrics as it travels to the
// coordinator: a sum or gauge in Value, or a histogram in Count and Sum with
// only its non-empty buckets, each counted in Counts under its upper bound in
// Le, and Over counting above the last bound. Sums and histograms are
// cumulative.
type metricPoint struct {
	Name   string            `json:"n"`
	Attrs  map[string]string `json:"a,omitempty"`
	Value  float64           `json:"v,omitempty"`
	Count  uint64            `json:"c,omitempty"`
	Sum    float64           `json:"s,omitempty"`
	Le     []float64         `json:"le,omitempty"`
	Counts []uint64          `json:"k,omitempty"`
	Over   uint64            `json:"o,omitempty"`
}

// metricsBatch is one collection of a worker's metrics.
type metricsBatch struct {
	At     time.Time     `json:"at"`
	Points []metricPoint `json:"p"`
}

// point returns the batch's point named name whose attributes include attrs.
func (b *metricsBatch) point(name string, attrs ...string) (metricPoint, bool) {
	if b == nil {
		return metricPoint{}, false
	}
next:
	for _, p := range b.Points {
		if p.Name != name {
			continue
		}
		for i := 0; i+1 < len(attrs); i += 2 {
			if p.Attrs[attrs[i]] != attrs[i+1] {
				continue next
			}
		}
		return p, true
	}
	return metricPoint{}, false
}

// total sums the values of every point named name.
func (b *metricsBatch) total(name string) float64 {
	if b == nil {
		return 0
	}
	var v float64
	for _, p := range b.Points {
		if p.Name == name {
			v += p.Value
		}
	}
	return v
}

// beatExporter is an OpenTelemetry metric exporter that hands each collection
// to send, which writes it into the worker's beat stream. Until send is set,
// collections are dropped.
type beatExporter struct {
	send atomic.Pointer[func(context.Context, *metricsBatch) error]
}

var _ sdkmetric.Exporter = (*beatExporter)(nil)

func (e *beatExporter) Temporality(k sdkmetric.InstrumentKind) metricdata.Temporality {
	return sdkmetric.DefaultTemporalitySelector(k)
}

func (e *beatExporter) Aggregation(k sdkmetric.InstrumentKind) sdkmetric.Aggregation {
	return sdkmetric.DefaultAggregationSelector(k)
}

func (e *beatExporter) Export(ctx context.Context, rm *metricdata.ResourceMetrics) error {
	send := e.send.Load()
	if send == nil {
		return nil
	}
	return (*send)(ctx, flattenMetrics(rm, time.Now()))
}

func (e *beatExporter) ForceFlush(context.Context) error { return nil }
func (e *beatExporter) Shutdown(context.Context) error   { return nil }

func flattenMetrics(rm *metricdata.ResourceMetrics, at time.Time) *metricsBatch {
	b := &metricsBatch{At: at}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				b.Points = appendNumbers(b.Points, m.Name, d.DataPoints)
			case metricdata.Sum[float64]:
				b.Points = appendNumbers(b.Points, m.Name, d.DataPoints)
			case metricdata.Gauge[int64]:
				b.Points = appendNumbers(b.Points, m.Name, d.DataPoints)
			case metricdata.Gauge[float64]:
				b.Points = appendNumbers(b.Points, m.Name, d.DataPoints)
			case metricdata.Histogram[int64]:
				b.Points = appendHistograms(b.Points, m.Name, d.DataPoints)
			case metricdata.Histogram[float64]:
				b.Points = appendHistograms(b.Points, m.Name, d.DataPoints)
			}
		}
	}
	return b
}

func appendNumbers[N int64 | float64](out []metricPoint, name string, dps []metricdata.DataPoint[N]) []metricPoint {
	for _, dp := range dps {
		out = append(out, metricPoint{Name: name, Attrs: attrMap(dp.Attributes), Value: float64(dp.Value)})
	}
	return out
}

func appendHistograms[N int64 | float64](out []metricPoint, name string, dps []metricdata.HistogramDataPoint[N]) []metricPoint {
	for _, dp := range dps {
		p := metricPoint{Name: name, Attrs: attrMap(dp.Attributes), Count: dp.Count, Sum: float64(dp.Sum)}
		for i, c := range dp.BucketCounts {
			switch {
			case c == 0:
			case i < len(dp.Bounds):
				p.Le = append(p.Le, dp.Bounds[i])
				p.Counts = append(p.Counts, c)
			default:
				p.Over += c
			}
		}
		out = append(out, p)
	}
	return out
}

func attrMap(set attribute.Set) map[string]string {
	if set.Len() == 0 {
		return nil
	}
	m := make(map[string]string, set.Len())
	for it := set.Iter(); it.Next(); {
		kv := it.Attribute()
		m[string(kv.Key)] = kv.Value.String()
	}
	return m
}

// Metric names wings records on a worker.
const (
	metricSlots       = "wings.slots"
	metricSlotsHeld   = "wings.slots.held"
	metricSlotsQueued = "wings.slots.queued"
	metricSlotsReady  = "wings.slots.ready"
	metricSlotOldest  = "wings.slots.oldest_wait"
	metricSlotWait    = "wings.slot.wait"
	metricProcessCPU  = "wings.process.cpu.time"
	metricGCCPU       = "wings.go.gc.cpu.time"
	metricSchedule    = "go.schedule.duration"
	metricAllocated   = "go.memory.allocated"
	metricDSAppend    = "durable_streams.append.bytes"
	metricDSAppendRec = "durable_streams.append.records"
	metricDSRead      = "durable_streams.read.records"
	metricDSBelow     = "durable_streams.read.below_floor"
	metricDSCompact   = "durable_streams.compactions"
	metricDSTxBegin   = "durable_streams.tx.begin"
	metricDSTxCommit  = "durable_streams.tx.commit"
	metricDSTxAbort   = "durable_streams.tx.abort"
	metricDSTxTime    = "durable_streams.tx.duration"
	metricDSRecovery  = "durable_streams.recovery.aborted"
	metricDSOpenTx    = "durable_streams.tx.open"
)

// waitBuckets are the bounds, in seconds, of the slot-wait and transaction
// duration histograms.
var waitBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 3, 5, 7.5, 10, 15, 20, 30, 45, 60, 120, 300, 600}

// workerMetrics is a worker process's OpenTelemetry pipeline: the Go runtime's
// metrics, the process's CPU, its broker's and its slots', collected every
// workerStatsInterval into its beat stream.
type workerMetrics struct {
	provider *sdkmetric.MeterProvider
	exporter *beatExporter
	// streams is its broker's metrics, for the broker to be started with.
	streams *otelStreamMetrics
}

func newWorkerMetrics(interval time.Duration) (*workerMetrics, error) {
	exp := &beatExporter{}
	// The runtime's readings are cached for the minimum interval, 15s when zero;
	// any longer than a collection's and two collections read the same values.
	fresh := runtime.WithMinimumReadMemStatsInterval(time.Nanosecond)
	var producerOpts []runtime.ProducerOption
	if o, ok := fresh.(runtime.ProducerOption); ok {
		producerOpts = append(producerOpts, o)
	}
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exp,
		sdkmetric.WithInterval(interval), sdkmetric.WithProducer(runtime.NewProducer(producerOpts...)))))
	m := &workerMetrics{provider: provider, exporter: exp}
	var err error
	if err = runtime.Start(runtime.WithMeterProvider(provider), fresh); err != nil {
		return nil, err
	}
	if m.streams, err = newOTelStreamMetrics(provider.Meter("durable_streams")); err != nil {
		return nil, err
	}
	meter := provider.Meter("wings")
	cpu, err := meter.Float64ObservableCounter(metricProcessCPU, metric.WithUnit("s"),
		metric.WithDescription("CPU time the worker process has used."))
	if err != nil {
		return nil, err
	}
	gc, err := meter.Float64ObservableCounter(metricGCCPU, metric.WithUnit("s"),
		metric.WithDescription("Estimated CPU time the Go runtime has spent on garbage collection."))
	if err != nil {
		return nil, err
	}
	if _, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		if d, ok := processCPU(); ok {
			o.ObserveFloat64(cpu, d.Seconds())
		}
		o.ObserveFloat64(gc, gcCPUSeconds())
		return nil
	}, cpu, gc); err != nil {
		return nil, err
	}
	return m, nil
}

// attach records n's slots and sends the collections into n's beat stream.
func (m *workerMetrics) attach(n *workerNode) error {
	meter := m.provider.Meter("wings")
	wait, err := meter.Float64Histogram(metricSlotWait, metric.WithUnit("s"),
		metric.WithDescription("How long a thread waited for a slot to run in."),
		metric.WithExplicitBucketBoundaries(waitBuckets...))
	if err != nil {
		return err
	}
	slots, err := meter.Int64ObservableGauge(metricSlots, metric.WithDescription("Threads the worker runs at once."))
	if err != nil {
		return err
	}
	held, err := meter.Int64ObservableGauge(metricSlotsHeld, metric.WithDescription("Slots held by a running thread."))
	if err != nil {
		return err
	}
	queued, err := meter.Int64ObservableGauge(metricSlotsQueued,
		metric.WithDescription("Threads dispatched here and not yet started, waiting for a slot."))
	if err != nil {
		return err
	}
	ready, err := meter.Int64ObservableGauge(metricSlotsReady,
		metric.WithDescription("Threads resuming from a wait, waiting for a slot."))
	if err != nil {
		return err
	}
	oldest, err := meter.Float64ObservableGauge(metricSlotOldest, metric.WithUnit("s"),
		metric.WithDescription("How long the longest-waiting thread has waited for a slot."))
	if err != nil {
		return err
	}
	if _, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		u := n.slots.usage(n.concurrency, time.Now())
		o.ObserveInt64(slots, int64(n.concurrency))
		o.ObserveInt64(held, int64(u.held))
		o.ObserveInt64(queued, int64(u.queued))
		o.ObserveInt64(ready, int64(u.ready))
		o.ObserveFloat64(oldest, u.oldest.Seconds())
		return nil
	}, slots, held, queued, ready, oldest); err != nil {
		return err
	}
	n.slots.wait = wait
	send := func(ctx context.Context, b *metricsBatch) error { return n.sendBeat(ctx, beatEnvelope{Metrics: b}) }
	m.exporter.send.Store(&send)
	return nil
}

func (m *workerMetrics) shutdown(ctx context.Context) error { return m.provider.Shutdown(ctx) }

// otelStreamMetrics records a broker's durable-streams metrics as OpenTelemetry
// instruments, attributed by stream group rather than by stream: a worker holds
// thousands of short-lived streams.
type otelStreamMetrics struct {
	appendRecords, appendBytes, readRecords, belowFloor, compactions metric.Int64Counter
	txBegin, txCommit, txAbort, recoveryAborted                      metric.Int64Counter
	txDuration                                                       metric.Float64Histogram

	groups sync.Map // group -> metric.MeasurementOption
	openTx sync.Map // stream -> int64
}

func newOTelStreamMetrics(meter metric.Meter) (*otelStreamMetrics, error) {
	m := &otelStreamMetrics{}
	counters := []struct {
		c    *metric.Int64Counter
		name string
		unit string
		desc string
	}{
		{&m.appendRecords, metricDSAppendRec, "{record}", "Records appended."},
		{&m.appendBytes, metricDSAppend, "By", "Value bytes appended."},
		{&m.readRecords, metricDSRead, "{record}", "Records read."},
		{&m.belowFloor, metricDSBelow, "{read}", "Reads that started below the stream's floor and skipped reclaimed records."},
		{&m.compactions, metricDSCompact, "{run}", "Compaction passes."},
		{&m.txBegin, metricDSTxBegin, "{tx}", "Transactions begun."},
		{&m.txCommit, metricDSTxCommit, "{tx}", "Transactions committed."},
		{&m.txAbort, metricDSTxAbort, "{tx}", "Transactions aborted."},
		{&m.recoveryAborted, metricDSRecovery, "{tx}", "Transactions aborted during recovery."},
	}
	var err error
	for _, c := range counters {
		if *c.c, err = meter.Int64Counter(c.name, metric.WithUnit(c.unit), metric.WithDescription(c.desc)); err != nil {
			return nil, err
		}
	}
	if m.txDuration, err = meter.Float64Histogram(metricDSTxTime, metric.WithUnit("s"),
		metric.WithDescription("Transaction lifetime, begin to finalize."),
		metric.WithExplicitBucketBoundaries(waitBuckets...)); err != nil {
		return nil, err
	}
	open, err := meter.Int64ObservableGauge(metricDSOpenTx, metric.WithUnit("{tx}"),
		metric.WithDescription("Open transactions."))
	if err != nil {
		return nil, err
	}
	if _, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		var n int64
		m.openTx.Range(func(_, v any) bool {
			n += v.(int64)
			return true
		})
		o.ObserveInt64(open, n)
		return nil
	}, open); err != nil {
		return nil, err
	}
	return m, nil
}

func (m *otelStreamMetrics) group(stream string) metric.AddOption {
	g := streamGroup(stream)
	if v, ok := m.groups.Load(g); ok {
		return v.(metric.AddOption)
	}
	v, _ := m.groups.LoadOrStore(g, metric.WithAttributeSet(attribute.NewSet(attribute.String("group", g))))
	return v.(metric.AddOption)
}

var _ streams.Metrics = (*otelStreamMetrics)(nil)

var bg = context.Background()

func (m *otelStreamMetrics) IncrAppendRecords(s string, n int64) {
	m.appendRecords.Add(bg, n, m.group(s))
}
func (m *otelStreamMetrics) IncrAppendBytes(s string, n int64) { m.appendBytes.Add(bg, n, m.group(s)) }
func (m *otelStreamMetrics) IncrReadRecords(s string, n int64) { m.readRecords.Add(bg, n, m.group(s)) }
func (m *otelStreamMetrics) IncrReadBelowFloor(s string)       { m.belowFloor.Add(bg, 1, m.group(s)) }
func (m *otelStreamMetrics) IncrCompactionRuns(s string)       { m.compactions.Add(bg, 1, m.group(s)) }
func (m *otelStreamMetrics) IncrTxBegin()                      { m.txBegin.Add(bg, 1) }
func (m *otelStreamMetrics) IncrTxCommit()                     { m.txCommit.Add(bg, 1) }
func (m *otelStreamMetrics) IncrTxAbort()                      { m.txAbort.Add(bg, 1) }
func (m *otelStreamMetrics) IncrRecoveryAborted(n int)         { m.recoveryAborted.Add(bg, int64(n)) }
func (m *otelStreamMetrics) ObserveTxDuration(d time.Duration) { m.txDuration.Record(bg, d.Seconds()) }
func (m *otelStreamMetrics) SetLSO(string, int64)              {}
func (m *otelStreamMetrics) SetHW(string, int64)               {}
func (m *otelStreamMetrics) SetOpenTxCount(s string, n int) {
	if n == 0 {
		m.openTx.Delete(s)
		return
	}
	m.openTx.Store(s, int64(n))
}
func (m *otelStreamMetrics) ForgetStream(s string) { m.openTx.Delete(s) }

// gcCPUSeconds is the runtime's estimate of the CPU time spent on garbage
// collection so far.
func gcCPUSeconds() float64 {
	s := []rtmetrics.Sample{{Name: "/cpu/classes/gc/total:cpu-seconds"}}
	rtmetrics.Read(s)
	if s[0].Value.Kind() != rtmetrics.KindFloat64 {
		return 0
	}
	return s[0].Value.Float64()
}
