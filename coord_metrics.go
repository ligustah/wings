package wings

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// Why a job was placed on another machine than it last ran on.
const (
	moveRebalanced = "rebalanced"
	moveHandedBack = "handed back"
	movePacked     = "packed"
	moveWoken      = "woken"
	moveLost       = "worker lost"
	moveOverdue    = "overdue"
	moveLostCommit = "lost commit"
	moveSendFailed = "send failed"
)

// Metric names the coordinator records.
const (
	metricMoves        = "wings.thread.moves"
	metricStartWait    = "wings.thread.start_wait"
	metricMovesPerJob  = "wings.thread.moves_per_job"
	metricMoveBytes    = "wings.thread.move.bytes"
	startAfterFirst    = "first"
	coordMetricsEvery  = 15 * time.Second
	coordMetricsWindow = schedWindow
)

var (
	movesBuckets = []float64{0, 1, 2, 3, 5, 10, 20, 50}
	byteBuckets  = []float64{0, 1 << 10, 4 << 10, 16 << 10, 64 << 10, 256 << 10, 1 << 20, 4 << 20, 16 << 20, 64 << 20, 256 << 20, 1 << 30}
)

// coordMetrics is the coordinator's own OpenTelemetry pipeline: how threads
// move between workers and how long they wait to start. A nil *coordMetrics
// records nothing.
type coordMetrics struct {
	provider  *sdkmetric.MeterProvider
	reader    *sdkmetric.ManualReader
	moves     metric.Int64Counter
	startWait metric.Float64Histogram
	perJob    metric.Int64Histogram
	moveBytes metric.Int64Histogram

	attrs sync.Map // attribute value -> metric.MeasurementOption

	mu   sync.Mutex
	ring []*metricsBatch // a collection every coordMetricsEvery over the window, oldest first
}

func newCoordMetrics() (*coordMetrics, error) {
	r := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(r))
	meter := provider.Meter("wings")
	m := &coordMetrics{provider: provider, reader: r}
	var err error
	if m.moves, err = meter.Int64Counter(metricMoves, metric.WithUnit("{move}"),
		metric.WithDescription("Threads placed on another machine than they last ran on, by reason.")); err != nil {
		return nil, err
	}
	if m.startWait, err = meter.Float64Histogram(metricStartWait, metric.WithUnit("s"),
		metric.WithDescription("How long a thread waited from being placed on a worker to starting there, "+
			"by what placed it: first for its first dispatch, else the reason it moved."),
		metric.WithExplicitBucketBoundaries(waitBuckets...)); err != nil {
		return nil, err
	}
	if m.perJob, err = meter.Int64Histogram(metricMovesPerJob, metric.WithUnit("{move}"),
		metric.WithDescription("How many times a settled thread moved between machines."),
		metric.WithExplicitBucketBoundaries(movesBuckets...)); err != nil {
		return nil, err
	}
	if m.moveBytes, err = meter.Int64Histogram(metricMoveBytes, metric.WithUnit("By"),
		metric.WithDescription("History a thread moved between machines had the next one replay, by reason."),
		metric.WithExplicitBucketBoundaries(byteBuckets...)); err != nil {
		return nil, err
	}
	return m, nil
}

func (m *coordMetrics) attr(key, value string) metric.MeasurementOption {
	k := key + "=" + value
	if v, ok := m.attrs.Load(k); ok {
		return v.(metric.MeasurementOption)
	}
	v, _ := m.attrs.LoadOrStore(k, metric.WithAttributeSet(attribute.NewSet(attribute.String(key, value))))
	return v.(metric.MeasurementOption)
}

func (m *coordMetrics) moved(reason string, stateBytes int64) {
	if m == nil {
		return
	}
	m.moves.Add(bg, 1, m.attr("reason", reason))
	m.moveBytes.Record(bg, stateBytes, m.attr("reason", reason))
}

func (m *coordMetrics) started(reason string, waited time.Duration) {
	if m == nil {
		return
	}
	if reason == "" {
		reason = startAfterFirst
	}
	m.startWait.Record(bg, waited.Seconds(), m.attr("after", reason))
}

func (m *coordMetrics) settled(moves int) {
	if m == nil {
		return
	}
	m.perJob.Record(bg, int64(moves))
}

func (m *coordMetrics) collect(ctx context.Context, at time.Time) *metricsBatch {
	var rm metricdata.ResourceMetrics
	if err := m.reader.Collect(ctx, &rm); err != nil {
		return &metricsBatch{At: at}
	}
	return flattenMetrics(&rm, at)
}

// sample keeps a collection every coordMetricsEvery, for view to take the
// window's rates against.
func (m *coordMetrics) sample(ctx context.Context, now time.Time) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if n := len(m.ring); n > 0 && now.Sub(m.ring[n-1].At) < coordMetricsEvery {
		return
	}
	m.ring = append(m.ring, m.collect(ctx, now))
	for len(m.ring) > 1 && now.Sub(m.ring[0].At) > coordMetricsWindow {
		m.ring = m.ring[1:]
	}
}

// threadsView is what the dashboard shows of how threads moved and waited
// over the window.
type threadsView struct {
	WindowMS int64 `json:"windowMs"`
	// Moves counts the window's moves by reason.
	Moves map[string]int `json:"moves"`
	// StartWaits are the window's waits from placement to start, by what
	// placed the thread.
	StartWaits map[string]waitSummary `json:"startWaits"`
	// MovesPerJob is of the threads that settled in the window.
	MovesPerJob waitSummary `json:"movesPerJob"`
	// MoveBytes is the history the window's moves had replayed, by reason.
	MoveBytes map[string]waitSummary `json:"moveBytes"`
}

type waitSummary struct {
	N   uint64  `json:"n"`
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	Max float64 `json:"max"`
}

func summarizeHistogram(p metricPoint) waitSummary {
	s := waitSummary{N: p.Count, P50: p.quantile(0.5), P95: p.quantile(0.95)}
	if len(p.Le) > 0 {
		s.Max = p.Le[len(p.Le)-1]
	}
	return s
}

func (m *coordMetrics) view(ctx context.Context, now time.Time) threadsView {
	out := threadsView{Moves: map[string]int{}, StartWaits: map[string]waitSummary{}, MoveBytes: map[string]waitSummary{}}
	if m == nil {
		return out
	}
	m.mu.Lock()
	var base *metricsBatch
	if len(m.ring) > 0 {
		base = m.ring[0]
	}
	m.mu.Unlock()
	cur := m.collect(ctx, now)
	if base != nil {
		out.WindowMS = now.Sub(base.At).Milliseconds()
	}
	for _, p := range cur.Points {
		var prev metricPoint
		if base != nil {
			prev, _ = base.point(p.Name, attrPairs(p.Attrs)...)
		}
		switch p.Name {
		case metricMoves:
			if n := int(p.Value - prev.Value); n > 0 {
				out.Moves[p.Attrs["reason"]] = n
			}
		case metricStartWait:
			if d := p.since(prev); d.Count > 0 {
				out.StartWaits[p.Attrs["after"]] = summarizeHistogram(d)
			}
		case metricMovesPerJob:
			out.MovesPerJob = summarizeHistogram(p.since(prev))
		case metricMoveBytes:
			if d := p.since(prev); d.Count > 0 {
				out.MoveBytes[p.Attrs["reason"]] = summarizeHistogram(d)
			}
		}
	}
	return out
}

func attrPairs(m map[string]string) []string {
	var out []string
	for k, v := range m {
		out = append(out, k, v)
	}
	return out
}
