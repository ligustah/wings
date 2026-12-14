package wings

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/ligustah/wings/flow"
)

// handleThreadEvents pages one thread's events, so the UI reads a history a
// window at a time: forwards from the offset "from", or backwards from "before",
// which defaults to its end.
func (d dashboard) handleThreadEvents(w http.ResponseWriter, r *http.Request) {
	run, thread := r.PathValue("run"), r.PathValue("thread")
	q := r.URL.Query()
	limit := 500
	if v, err := strconv.Atoi(q.Get("limit")); err == nil && v > 0 {
		limit = v
	}
	store, err := d.store()
	if err != nil {
		storeError(w, err)
		return
	}
	var page flow.EventPage
	if from, perr := strconv.ParseInt(q.Get("from"), 10, 64); perr == nil {
		page, err = flow.ReadEvents(r.Context(), store, run, thread, max(0, from), limit)
	} else {
		before, perr := strconv.ParseInt(q.Get("before"), 10, 64)
		if perr != nil {
			var info flow.ThreadInfo
			if info, err = flow.InspectThread(r.Context(), store, run, thread); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			before = info.End
		}
		page, err = flow.ReadEventsBefore(r.Context(), store, run, thread, before, limit)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, page)
}

func storeError(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	if errors.Is(err, errEngineReleased) {
		code = http.StatusServiceUnavailable
	}
	http.Error(w, err.Error(), code)
}

// inspectStore returns a read-only view of the engine's recorded histories,
// including the threads that ran as jobs on workers (inspect_store.go).
func (c *Cluster) inspectStore() (*inspectionStore, error) {
	client, err := c.sharedClient()
	if err != nil {
		return nil, err
	}
	c.inspectOnce.Do(func() { c.inspected = newInspectionStore(client) })
	return c.inspected, nil
}
