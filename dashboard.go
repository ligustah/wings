package wings

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/ligustah/wings/flow"
)

// The UI follows one JSON object, its entries keyed by id. GET /api/live streams
// it as server-sent events: the whole object first, then every liveInterval a
// JSON merge patch (RFC 7396) with what changed. GET /api/state answers it once.

// liveInterval is the time between two looks at what changed.
const liveInterval = schedInterval

// The views a client can follow; each holds only what its page draws.
const (
	viewOverview = "overview"
	viewRun      = "run"
	viewStreams  = "streams"
)

// dashState is everything one view of the UI draws.
type dashState struct {
	Status statusView `json:"status"`
	// Runs is the recorded runs' status, by name.
	Runs map[string]string `json:"runs"`
	// Error is why the runs could not be read.
	Error string `json:"error,omitempty"`

	Workers map[string]workerView  `json:"workers,omitempty"`
	Booting []bootingMachine       `json:"booting,omitempty"`
	Pending map[string]pendingView `json:"pending,omitempty"`
	Sched   *schedView             `json:"sched,omitempty"`

	Run     *runView     `json:"run,omitempty"`
	Streams *streamsView `json:"streams,omitempty"`
}

// runView is one run's threads with recorded history, by id.
type runView struct {
	Name    string                     `json:"name"`
	Threads map[string]flow.ThreadInfo `json:"threads"`
}

// dashboard serves the UI and the API behind it, for a live coordinator and for
// a stopped run's data directory alike.
type dashboard struct {
	state func(ctx context.Context, view, run string) dashState
	store func() (*inspectionStore, error)
}

func (d dashboard) register(mux *http.ServeMux) {
	d.state = oneAtATime(d.state)
	mux.HandleFunc("GET /api/state", d.handleState)
	mux.HandleFunc("GET /api/live", d.handleLive)
	mux.HandleFunc("GET /api/runs/{run}/threads/{thread}", d.handleThreadEvents)
	mux.Handle("GET /", uiStatic())
}

// stateMemory is how long a built state is kept for requests that waited for it.
const stateMemory = time.Minute

// oneAtATime builds one state at a time and answers every request that was
// waiting for the same view with it. A build runs to its end even when its
// client gives up: one that times out and retries would otherwise start the same
// slow read over and over. A request whose client is gone stops waiting.
func oneAtATime(build func(ctx context.Context, view, run string) dashState) func(ctx context.Context, view, run string) dashState {
	type key struct{ view, run string }
	type built struct {
		state dashState
		at    time.Time
	}
	turn := make(chan struct{}, 1)
	kept := map[key]built{} // held by whoever has the turn
	return func(ctx context.Context, view, run string) dashState {
		asked := time.Now()
		select {
		case turn <- struct{}{}:
			defer func() { <-turn }()
		case <-ctx.Done():
			return dashState{Error: ctx.Err().Error()}
		}
		if ctx.Err() != nil {
			return dashState{Error: ctx.Err().Error()}
		}
		k := key{view, run}
		if b, ok := kept[k]; ok && b.at.After(asked) {
			return b.state
		}
		state := build(context.WithoutCancel(ctx), view, run)
		now := time.Now()
		maps.DeleteFunc(kept, func(_ key, b built) bool { return now.Sub(b.at) > stateMemory })
		kept[k] = built{state, now}
		return state
	}
}

func (d dashboard) handleState(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	writeJSON(w, d.state(r.Context(), q.Get("view"), q.Get("run")))
}

func (d dashboard) handleLive(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	out := http.NewResponseController(w)
	tick := time.NewTicker(liveInterval)
	defer tick.Stop()

	var last map[string]any
	for {
		state, err := plainJSON(d.state(r.Context(), q.Get("view"), q.Get("run")))
		if err != nil || r.Context().Err() != nil {
			return
		}
		event, data := "patch", mergePatch(last, state)
		if last == nil {
			event, data = "state", state
		}
		last = state
		if len(data) > 0 {
			b, err := json.Marshal(data)
			if err != nil {
				return
			}
			_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
		} else {
			// A comment: writing is how a client that went away is noticed.
			_, _ = fmt.Fprint(w, ":\n\n")
		}
		if err := out.Flush(); err != nil {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-tick.C:
		}
	}
}

// plainJSON is v as the generic JSON object it encodes to, for comparing. Nulls
// are dropped, since a merge patch cannot carry one, and fractions are rounded,
// so that noise in their last digits is not a change.
func plainJSON(v any) (map[string]any, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var out map[string]any
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	return tidyJSON(out).(map[string]any), nil
}

func tidyJSON(v any) any {
	switch v := v.(type) {
	case map[string]any:
		for k, e := range v {
			if e == nil {
				delete(v, k)
				continue
			}
			v[k] = tidyJSON(e)
		}
	case []any:
		for i, e := range v {
			v[i] = tidyJSON(e)
		}
	case json.Number:
		if strings.ContainsAny(v.String(), ".eE") {
			if f, err := v.Float64(); err == nil {
				return json.Number(strconv.FormatFloat(f, 'g', 6, 64))
			}
		}
	}
	return v
}

// mergePatch is the JSON merge patch that turns from into to, empty when they
// are equal. Neither may hold a null.
func mergePatch(from, to map[string]any) map[string]any {
	patch := map[string]any{}
	for k, next := range to {
		prev, ok := from[k]
		if !ok {
			patch[k] = next
			continue
		}
		a, aok := prev.(map[string]any)
		b, bok := next.(map[string]any)
		if aok && bok {
			if sub := mergePatch(a, b); len(sub) > 0 {
				patch[k] = sub
			}
		} else if !reflect.DeepEqual(prev, next) {
			patch[k] = next
		}
	}
	for k := range from {
		if _, ok := to[k]; !ok {
			patch[k] = nil
		}
	}
	return patch
}

// readRuns fills in what is read from recorded history: the runs, and the one
// looked at.
func (s *dashState) readRuns(ctx context.Context, store *inspectionStore, view, run string) error {
	runs, err := store.ListRuns(ctx)
	if err != nil {
		return err
	}
	s.Runs = make(map[string]string, len(runs))
	for _, name := range runs {
		info, err := store.header(ctx, name, flow.MainThread)
		if err != nil {
			return err
		}
		s.Runs[name] = info.Status
	}
	if view == viewRun && run != "" {
		threads, err := store.headers(ctx, run)
		if err != nil {
			return err
		}
		s.Run = &runView{Name: run, Threads: threads}
	}
	return nil
}

// dashState is the live coordinator's state for one view.
func (c *Cluster) dashState(ctx context.Context, view, run string) dashState {
	out := dashState{Status: c.viewStatus()}
	store, err := c.inspectStore()
	if err == nil {
		err = out.readRuns(ctx, store, view, run)
	}
	if err != nil {
		out.Error = err.Error()
	}
	switch view {
	case viewStreams:
		if c.streamMetrics != nil {
			v := c.streamMetrics.view()
			out.Streams = &v
		}
	case viewRun:
		out.Pending = c.viewPending(run)
	default:
		out.Workers, out.Booting, out.Pending = c.viewWorkers(), c.viewBooting(), c.viewPending("")
		if c.sched != nil {
			v := c.sched.view()
			v.Threads = c.metrics.view(ctx, time.Now())
			out.Sched = &v
		}
	}
	return out
}
