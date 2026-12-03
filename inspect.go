package wings

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"runtime"
	"time"

	"github.com/ligustah/wings/flow"
)

// statsInterval is how often the inspection server logs runtime stats.
const statsInterval = 5 * time.Minute

// The inspection API: a read-only view of the cluster served over HTTP when
// Config.UI is set. It reports the live runtime state — workers, the pending
// queue, a cluster summary — that lives only in the coordinator's memory, plus
// the recorded runs; see runs.go for run detail. The handlers only read, under
// the cluster's lock.

// startUI serves the inspection API (and the embedded web UI) on addr.
func (c *Cluster) startUI(addr string) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("wings: serve the UI on %s: %w", addr, err)
	}
	srv := &http.Server{Handler: c.uiHandler()}
	c.uiSrv = srv
	c.uiAddr = lis.Addr().String()
	// Not under c.wg: Stop waits on c.wg partway through teardown, but the UI must
	// stay up THROUGH teardown so a Stop-phase hang is still pprof-dumpable. Stop
	// closes this server last.
	go func() {
		if err := srv.Serve(lis); err != nil && err != http.ErrServerClosed {
			c.log.Error("wings: UI server stopped", "err", err)
		}
	}()
	c.log.Info("wings: serving the inspection UI", "addr", c.uiAddr)
	c.wg.Go(c.logRuntimeStats)
	c.wg.Go(c.sampleSched)
	return nil
}

// logRuntimeStats logs the live goroutine count, heap/total memory and how fast
// workers' output is coming home every statsInterval while the inspection
// server runs — a cheap always-on signal for goroutine or memory growth, or for
// a link too slow for what the jobs write. To see what is churning (short-lived
// goroutines by call site) rather than the live count, capture the execution
// trace at /debug/pprof/trace.
func (c *Cluster) logRuntimeStats() {
	t := time.NewTicker(statsInterval)
	defer t.Stop()
	var (
		m      runtime.MemStats
		pulled int64
	)
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
			runtime.ReadMemStats(&m)
			attrs := []any{"goroutines", runtime.NumGoroutine(), "heapMB", m.HeapAlloc >> 20, "sysMB", m.Sys >> 20}
			if now := c.pulledBytes.Load(); now > pulled {
				attrs = append(attrs, "pulled_mb_per_s", fmt.Sprintf("%.1f", float64(now-pulled)/(1<<20)/statsInterval.Seconds()))
				pulled = now
			}
			if spent := c.spend.total(time.Now()); spent > 0 {
				attrs = append(attrs, "usd_spent", fmt.Sprintf("%.2f", spent))
			}
			c.log.Info("wings: runtime", attrs...)
		}
	}
}

func (c *Cluster) uiHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/status", c.handleStatus)
	mux.HandleFunc("GET /api/workers", c.handleWorkers)
	mux.HandleFunc("GET /api/booting", c.handleBooting)
	mux.HandleFunc("GET /api/pending", c.handlePending)
	mux.HandleFunc("GET /api/sched", c.handleSched)
	mux.HandleFunc("GET /api/streams", c.handleStreams)
	mux.HandleFunc("GET /api/metrics", c.handleMetrics)
	runAPI{store: c.inspectStore}.register(mux)
	// pprof on the same local endpoint: /debug/pprof/goroutine for a live
	// goroutine profile by call site, /debug/pprof/trace for goroutine churn.
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	mux.Handle("GET /", uiStatic())
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

type statusView struct {
	Target      string `json:"target"`
	Dir         string `json:"dir"`
	Workers     int    `json:"workers"`
	Outstanding int    `json:"outstanding"`
	MinWorkers  int    `json:"minWorkers"`
	MaxWorkers  int    `json:"maxWorkers"`
	// Concurrency is the configured slots per worker; 0 lets each worker decide.
	Concurrency int `json:"concurrency"`
	// SpentUSD is what the priced machines this coordinator has held cost so far.
	SpentUSD float64 `json:"spentUSD,omitempty"`
}

func (c *Cluster) handleStatus(w http.ResponseWriter, _ *http.Request) {
	c.mu.Lock()
	available := 0
	for _, wk := range c.workers {
		if wk.available() {
			available++
		}
	}
	out := statusView{
		Target:      targetName(c.cfg.Target.kind),
		Dir:         c.dir,
		Workers:     available,
		Outstanding: len(c.pending),
		MinWorkers:  c.cfg.Scaling.Min,
		MaxWorkers:  c.cfg.Scaling.Max,
		Concurrency: c.cfg.Concurrency,
	}
	c.mu.Unlock()
	out.SpentUSD = c.spend.total(time.Now())
	writeJSON(w, out)
}

type workerView struct {
	ID       string `json:"id"`
	Kind     string `json:"kind"`
	Inflight int    `json:"inflight"`
	Blocked  int    `json:"blocked"`
	Load     int    `json:"load"`
	Draining bool   `json:"draining"`
	// Emptying says its threads are being moved off it so it can be retired.
	Emptying bool `json:"emptying,omitempty"`
	// PricePerHour is what its machine costs, in US dollars; zero when not known.
	PricePerHour float64    `json:"pricePerHour,omitempty"`
	Dead         bool       `json:"dead"`
	IdleSince    *time.Time `json:"idleSince,omitempty"`
	// Stats is the worker's latest report of its own resource use.
	Stats *workerStats `json:"stats,omitempty"`
	// Metrics is what its latest metrics say of its slot queue and its broker.
	Metrics *workerMetricsView `json:"metrics,omitempty"`
	// Advice is set when its concurrency looks too high for the work.
	Advice *concurrencyAdvice `json:"advice,omitempty"`
}

func (c *Cluster) handleWorkers(w http.ResponseWriter, _ *http.Request) {
	c.mu.Lock()
	out := make([]workerView, 0, len(c.workers))
	for _, wk := range c.workers {
		v := workerView{
			ID:           wk.id,
			Kind:         workerKind(wk),
			Inflight:     wk.inflight,
			Blocked:      wk.blocked,
			Load:         wk.load(),
			Draining:     wk.draining,
			Emptying:     wk.vacating,
			PricePerHour: wk.price(),
			Dead:         wk.dead.Load(),
		}
		if wk.stats != nil {
			st := *wk.stats
			v.Stats = &st
		}
		if wk.advice != nil {
			a := *wk.advice
			v.Advice = &a
		}
		v.Metrics = viewMetrics(wk.metrics, wk.prevMetrics)
		if !wk.idleSince.IsZero() {
			t := wk.idleSince
			v.IdleSince = &t
		}
		out = append(out, v)
	}
	c.mu.Unlock()
	writeJSON(w, out)
}

type pendingView struct {
	ID      string `json:"id"`
	Func    string `json:"fn,omitempty"`
	Run     string `json:"run,omitempty"`
	Thread  string `json:"thread,omitempty"`
	Attempt int    `json:"attempt"`
	Worker  string `json:"worker,omitempty"`
	Blocked bool   `json:"blocked"`
	Placed  bool   `json:"placed"`
	Yielded bool   `json:"yielded"`
	// State is one of queued, requeued, dispatched, running, blocked, evicted
	// or yielded.
	State   string    `json:"state"`
	Since   time.Time `json:"since"`
	Started time.Time `json:"started,omitzero"`
	Beat    time.Time `json:"beat,omitzero"`
	// Progress is the latest checkpoint the job heartbeated, formatted for display.
	Progress string `json:"progress,omitempty"`
	// Report is the latest [flow.Report], with how fast it advances.
	Report *reportView `json:"report,omitempty"`
	// Moves is how many times the job moved between machines; StateBytes the
	// history a move would have the next worker replay.
	Moves      int   `json:"moves,omitempty"`
	StateBytes int64 `json:"stateBytes,omitempty"`
}

func (c *Cluster) handlePending(w http.ResponseWriter, _ *http.Request) {
	c.mu.Lock()
	out := make([]pendingView, 0, len(c.pending))
	for _, p := range c.pending {
		v := pendingView{
			ID:         p.job.ID,
			Func:       p.job.Func,
			Run:        p.job.Run,
			Thread:     p.job.Thread,
			Attempt:    p.job.Attempt,
			Blocked:    p.blocked,
			Placed:     p.placed,
			Yielded:    p.yield != nil,
			State:      p.state(),
			Since:      p.since,
			Started:    p.started,
			Beat:       p.beat,
			Progress:   flow.FormatProgress(p.checkpoint),
			Moves:      p.moves,
			StateBytes: p.stateBytes,
		}
		if p.worker != nil {
			v.Worker = p.worker.id
		}
		if p.report != nil {
			v.Report = &reportView{Report: *p.report, Rate: p.pace.rate(), ETA: p.pace.eta(*p.report)}
		}
		out = append(out, v)
	}
	c.mu.Unlock()
	writeJSON(w, out)
}

// reportView is a job's latest report, with Rate its units per second over the
// last few minutes and ETA when it should finish at that rate; zero when unknown.
type reportView struct {
	flow.Report
	Rate float64   `json:"rate,omitempty"`
	ETA  time.Time `json:"eta,omitzero"`
}

// state names where a job stands, for the UI. Call with Cluster.mu.
func (p *pendingJob) state() string {
	switch {
	case p.yield != nil:
		return "yielded"
	case p.worker == nil && p.placed:
		return "requeued"
	case p.worker == nil:
		return "queued"
	case p.started.IsZero():
		return "dispatched"
	case p.blocked && p.evicted:
		return "evicted"
	case p.blocked:
		return "blocked"
	default:
		return "running"
	}
}

// workerKind names how a worker runs, for the UI.
func workerKind(w *workerConn) string {
	switch {
	case w.node != nil:
		return "inprocess"
	case w.machine != nil:
		return "remote"
	case w.proc != nil:
		return "local"
	default:
		return "unknown"
	}
}

// targetName is a target kind as a word, for the UI.
func targetName(k targetKind) string {
	switch k {
	case targetInProcess:
		return "inprocess"
	case targetLocalProcess:
		return "local"
	case targetRemote:
		return "remote"
	default:
		return "unknown"
	}
}
