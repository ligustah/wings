package wings

import (
	"cmp"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	streams "github.com/ligustah/durable_streams"
)

// streamMetrics is the coordinator engine's durable-streams metrics, kept for
// the UI: totals per stream while this process holds it, and its rates as
// trends. Bounded by the streams held, since the engine forgets a stream it
// stops holding.
type streamMetrics struct {
	streams sync.Map // stream name -> *streamCounters

	txBegin, txCommit, txAbort, recoveryAborted atomic.Int64
	txNanos                                     atomic.Int64

	mu     sync.Mutex
	prevAt time.Time
	seen   time.Duration // fed to the trends so far
	prev   map[string]streamTotals
	rates  map[string]streamRate
	prevTx int64
	txRate trend
}

var _ streams.Metrics = (*streamMetrics)(nil)

type streamCounters struct {
	appendRecords, appendBytes, readRecords, belowFloor, compactions atomic.Int64
	hw, lso, openTx                                                  atomic.Int64
}

type streamTotals struct {
	AppendRecords int64 `json:"appendRecords"`
	AppendBytes   int64 `json:"appendBytes"`
	ReadRecords   int64 `json:"readRecords"`
	BelowFloor    int64 `json:"belowFloor,omitempty"`
	Compactions   int64 `json:"compactions,omitempty"`
	HW            int64 `json:"hw"`
	LSO           int64 `json:"lso"`
	OpenTx        int64 `json:"openTx,omitempty"`
}

type streamRate struct {
	AppendRecords trend `json:"appendRecords"`
	AppendBytes   trend `json:"appendBytes"`
	ReadRecords   trend `json:"readRecords"`
}

func (r streamRate) plus(o streamRate) streamRate {
	return streamRate{r.AppendRecords.plus(o.AppendRecords), r.AppendBytes.plus(o.AppendBytes), r.ReadRecords.plus(o.ReadRecords)}
}

func (r streamRate) over(seen time.Duration) streamRate {
	return streamRate{r.AppendRecords.over(seen), r.AppendBytes.over(seen), r.ReadRecords.over(seen)}
}

func newStreamMetrics() *streamMetrics { return &streamMetrics{} }

func (m *streamMetrics) of(stream string) *streamCounters {
	if v, ok := m.streams.Load(stream); ok {
		return v.(*streamCounters)
	}
	v, _ := m.streams.LoadOrStore(stream, new(streamCounters))
	return v.(*streamCounters)
}

func (m *streamMetrics) IncrAppendRecords(stream string, n int64) { m.of(stream).appendRecords.Add(n) }
func (m *streamMetrics) IncrAppendBytes(stream string, n int64)   { m.of(stream).appendBytes.Add(n) }
func (m *streamMetrics) IncrReadRecords(stream string, n int64)   { m.of(stream).readRecords.Add(n) }
func (m *streamMetrics) IncrReadBelowFloor(stream string)         { m.of(stream).belowFloor.Add(1) }
func (m *streamMetrics) IncrCompactionRuns(stream string)         { m.of(stream).compactions.Add(1) }
func (m *streamMetrics) SetLSO(stream string, lso int64)          { m.of(stream).lso.Store(lso) }
func (m *streamMetrics) SetHW(stream string, hw int64)            { m.of(stream).hw.Store(hw) }
func (m *streamMetrics) SetOpenTxCount(stream string, n int)      { m.of(stream).openTx.Store(int64(n)) }
func (m *streamMetrics) ForgetStream(stream string)               { m.streams.Delete(stream) }
func (m *streamMetrics) IncrTxBegin()                             { m.txBegin.Add(1) }
func (m *streamMetrics) IncrTxCommit()                            { m.txCommit.Add(1) }
func (m *streamMetrics) IncrTxAbort()                             { m.txAbort.Add(1) }
func (m *streamMetrics) IncrRecoveryAborted(n int)                { m.recoveryAborted.Add(int64(n)) }
func (m *streamMetrics) ObserveTxDuration(d time.Duration)        { m.txNanos.Add(int64(d)) }

func (m *streamMetrics) totals() map[string]streamTotals {
	out := map[string]streamTotals{}
	m.streams.Range(func(k, v any) bool {
		c := v.(*streamCounters)
		out[k.(string)] = streamTotals{
			AppendRecords: c.appendRecords.Load(), AppendBytes: c.appendBytes.Load(),
			ReadRecords: c.readRecords.Load(), BelowFloor: c.belowFloor.Load(),
			Compactions: c.compactions.Load(), HW: c.hw.Load(), LSO: c.lso.Load(), OpenTx: c.openTx.Load(),
		}
		return true
	})
	return out
}

// sample folds the rates since the previous sample into the trends and keeps
// this one as the next base.
func (m *streamMetrics) sample(now time.Time) {
	cur := m.totals()
	commits := m.txCommit.Load()
	m.mu.Lock()
	defer m.mu.Unlock()
	if dt := now.Sub(m.prevAt); !m.prevAt.IsZero() && dt > 0 {
		secs := dt.Seconds()
		rates := make(map[string]streamRate, len(cur))
		for name, t := range cur {
			p := m.prev[name] // a stream new since the last sample counts from zero
			r := m.rates[name]
			r.AppendRecords.add(float64(t.AppendRecords-p.AppendRecords)/secs, dt)
			r.AppendBytes.add(float64(t.AppendBytes-p.AppendBytes)/secs, dt)
			r.ReadRecords.add(float64(t.ReadRecords-p.ReadRecords)/secs, dt)
			rates[name] = r
		}
		m.rates = rates
		m.txRate.add(float64(commits-m.prevTx)/secs, dt)
		m.seen += dt
	}
	m.prevAt, m.prev, m.prevTx = now, cur, commits
}

// streamGroup gathers the streams of one kind: the name, less its partition,
// up to its second dot ("wings.history", "flow.thread").
func streamGroup(name string) string {
	if i := strings.LastIndexByte(name, '/'); i >= 0 {
		name = name[:i]
	}
	if i := strings.IndexByte(name, '.'); i >= 0 {
		if j := strings.IndexByte(name[i+1:], '.'); j >= 0 {
			return name[:i+1+j]
		}
	}
	return name
}

type streamView struct {
	Name   string       `json:"name"`
	Group  string       `json:"group"`
	Totals streamTotals `json:"totals"`
	Rate   streamRate   `json:"rate"`
}

type streamGroupView struct {
	Group   string       `json:"group"`
	Streams int          `json:"streams"`
	Totals  streamTotals `json:"totals"`
	Rate    streamRate   `json:"rate"`
}

type streamsView struct {
	Enabled  bool              `json:"enabled"`
	Count    int               `json:"count"`
	Groups   []streamGroupView `json:"groups"`
	Top      []streamView      `json:"top"`
	TxBegin  int64             `json:"txBegin"`
	TxCommit int64             `json:"txCommit"`
	TxAbort  int64             `json:"txAbort"`
	TxRate   trend             `json:"txRate"`
	// TxMeanMS is the mean transaction lifetime since the process started.
	TxMeanMS float64 `json:"txMeanMs"`
}

// streamsTop bounds how many single streams the view lists; the groups cover the rest.
const streamsTop = 100

func (m *streamMetrics) view() streamsView {
	cur := m.totals()
	m.mu.Lock()
	rates, txRate, seen := m.rates, m.txRate, m.seen
	m.mu.Unlock()

	out := streamsView{Enabled: true, Count: len(cur), TxRate: txRate.over(seen),
		TxBegin: m.txBegin.Load(), TxCommit: m.txCommit.Load(), TxAbort: m.txAbort.Load()}
	if done := out.TxCommit + out.TxAbort; done > 0 {
		out.TxMeanMS = float64(m.txNanos.Load()) / float64(done) / 1e6
	}
	groups := map[string]*streamGroupView{}
	all := make([]streamView, 0, len(cur))
	for name, t := range cur {
		v := streamView{Name: name, Group: streamGroup(name), Totals: t, Rate: rates[name].over(seen)}
		all = append(all, v)
		g := groups[v.Group]
		if g == nil {
			g = &streamGroupView{Group: v.Group}
			groups[v.Group] = g
		}
		g.Streams++
		g.Totals.AppendRecords += t.AppendRecords
		g.Totals.AppendBytes += t.AppendBytes
		g.Totals.ReadRecords += t.ReadRecords
		g.Totals.BelowFloor += t.BelowFloor
		g.Totals.OpenTx += t.OpenTx
		g.Rate = g.Rate.plus(v.Rate)
	}
	for _, g := range groups {
		out.Groups = append(out.Groups, *g)
	}
	slices.SortFunc(out.Groups, func(a, b streamGroupView) int {
		return cmp.Or(cmp.Compare(b.Totals.AppendBytes, a.Totals.AppendBytes), cmp.Compare(a.Group, b.Group))
	})
	// Busiest first: by the middle window's write rate, steadier than the
	// newest, then by bytes ever written.
	slices.SortFunc(all, func(a, b streamView) int {
		return cmp.Or(cmp.Compare(b.Rate.AppendBytes[1], a.Rate.AppendBytes[1]),
			cmp.Compare(b.Totals.AppendBytes, a.Totals.AppendBytes), cmp.Compare(a.Name, b.Name))
	})
	out.Top = all[:min(len(all), streamsTop)]
	return out
}

func (c *Cluster) handleStreams(w http.ResponseWriter, _ *http.Request) {
	if c.streamMetrics == nil {
		writeJSON(w, streamsView{})
		return
	}
	writeJSON(w, c.streamMetrics.view())
}
