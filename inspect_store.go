package wings

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/ligustah/commitlog"
	"github.com/ligustah/durable_streams/dsclient"
	"github.com/ligustah/durable_streams/dswire"

	"github.com/ligustah/wings/flow"
	"github.com/ligustah/wings/flow/protos"
)

// A thread forked onto a worker keeps its history on a wings.history.* job
// stream, not a flow.thread.* one, so the coordinator's own store shows only the
// threads that ran in its process — a run that fans out to workers looks like a
// single main thread with nothing under its forks. inspectionStore fills the
// gap: it reads each job history's opening RunStart to learn the run and thread
// it belongs to (RunStartEvent carries both; see attempt.go) and serves those
// threads' events alongside the coordinator's, so a post-mortem sees the whole
// fork tree. Read-only.

// jobHeadWindow is how many of a job history's first events to scan for the
// RunStart that names its run and thread; that RunStart is the stream's first
// event, so a small window finds it.
const jobHeadWindow = 4

// indexFresh is how long an index answers before the streams are listed again.
const indexFresh = time.Second

type inspectionStore struct {
	base   flow.Store
	client *dsclient.Client

	mu     sync.Mutex
	listed time.Time // when the index was built
	runs   []string
	// place[run][thread] is where a thread's events live: "" for the
	// coordinator's own flow.thread.* stream, or a wings.history.* stream name for
	// a thread that ran as a job. Replaced, never changed.
	place map[string]map[string]string
	// jobs is what has been read of each job history so far.
	jobs map[string]*jobHistory
	// own is what has been read of each of the coordinator's threads so far.
	own map[threadKey]*ownThread
}

type threadKey struct{ run, thread string }

// ownThread is the header of one of the coordinator's threads. Its events can be
// hundreds of megabytes each, so none is read twice, nor by two callers at once.
type ownThread struct {
	mu   sync.Mutex
	read bool
	info flow.ThreadInfo
}

// jobHistory is what the inspector knows of one job's history stream, so that a
// history is read through once and then only for what was added.
type jobHistory struct {
	run, thread string // whose history it is, once its RunStart was read

	mu      sync.Mutex
	next    int64
	threads map[string]flow.ThreadInfo
}

// newInspectionStore returns a read-only store that surfaces both the
// coordinator's own thread histories and the worker-job histories in client's
// engine as one run tree. It remembers what it read, so keep one per engine.
func newInspectionStore(client *dsclient.Client) *inspectionStore {
	return &inspectionStore{base: flow.NewStore(client), client: client,
		jobs: map[string]*jobHistory{}, own: map[threadKey]*ownThread{}}
}

func (s *inspectionStore) openEvents(name string) (*dsclient.Stream[*protos.Event], error) {
	st, err := s.client.OpenStream[*protos.Event](name, dsclient.WithCodec[*protos.Event](
		dswire.ReflectCodec[*protos.Event]{New: func() *protos.Event { return &protos.Event{} }},
	))
	if err != nil {
		return nil, fmt.Errorf("wings: open history %s: %w", name, err)
	}
	return st, nil
}

// originOf reads a job history's opening RunStart to learn the run and thread it
// records. ok is false for a history with no RunStart in its head, and for one
// being reclaimed — an abandoned attempt's history, dropped on settle, is still
// listed for a moment after its log is gone (see dropOutputsOf); reading it then
// yields [commitlog.ErrCommitLogDeleted], which is not an error for the inspector:
// the live attempt's history remains, so skip this one.
func (s *inspectionStore) originOf(ctx context.Context, name string) (run, thread string, ok bool, err error) {
	st, err := s.openEvents(name)
	if err != nil {
		if errors.Is(err, commitlog.ErrCommitLogDeleted) {
			return "", "", false, nil
		}
		return "", "", false, err
	}
	recs, err := st.Read(ctx, 0, jobHeadWindow)
	if err != nil {
		if errors.Is(err, commitlog.ErrCommitLogDeleted) {
			return "", "", false, nil
		}
		return "", "", false, fmt.Errorf("wings: read history head %s: %w", name, err)
	}
	for _, r := range recs {
		if start := r.Record.GetRunStart(); start != nil {
			return start.GetWorkflowName(), start.GetInstanceId(), true, nil
		}
	}
	return "", "", false, nil
}

// index returns the run→thread→location map and the runs, sorted.
func (s *inspectionStore) index(ctx context.Context) (map[string]map[string]string, []string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.place != nil && time.Since(s.listed) < indexFresh {
		return s.place, s.runs, nil
	}
	names, err := s.client.ListStreams(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("wings: list streams: %w", err)
	}

	place := map[string]map[string]string{}
	set := func(run, thread, where string) {
		if place[run] == nil {
			place[run] = map[string]string{}
		}
		place[run][thread] = where
	}
	attempts := map[string]int{} // by job history
	for _, name := range names {
		o, ok := parseOutput(name)
		if !ok || o.Prefix != historyPrefix {
			continue
		}
		j := s.jobs[name]
		if j == nil {
			run, thread, ok, err := s.originOf(ctx, name)
			if err != nil {
				return nil, nil, err
			}
			if !ok || run == "" {
				continue
			}
			j = &jobHistory{run: run, thread: thread, threads: map[string]flow.ThreadInfo{}}
			s.jobs[name] = j
		}
		// A moved or retried thread has a history per attempt under one job; the
		// latest attempt is the one to show.
		if at, seen := place[j.run][j.thread]; !seen || o.Attempt > attempts[at] {
			set(j.run, j.thread, name)
		}
		attempts[name] = o.Attempt
	}
	// The coordinator's own threads win over a job history of the same name: they
	// are the live record a resume replays from.
	for _, name := range names {
		if run, thread, ok := flow.ParseThreadStream(name); ok {
			set(run, thread, "")
		}
	}

	maps.DeleteFunc(s.jobs, func(name string, _ *jobHistory) bool { _, listed := attempts[name]; return !listed })
	maps.DeleteFunc(s.own, func(k threadKey, _ *ownThread) bool { _, listed := place[k.run][k.thread]; return !listed })
	s.place, s.runs, s.listed = place, slices.Sorted(maps.Keys(place)), time.Now()
	return place, s.runs, nil
}

// header returns a thread's header, reading only what was recorded since it was
// last asked for where it can.
func (s *inspectionStore) header(ctx context.Context, run, thread string) (flow.ThreadInfo, error) {
	where, _, err := s.locate(ctx, run, thread)
	if err != nil {
		return flow.ThreadInfo{}, err
	}
	if where != "" {
		return s.jobHeader(ctx, where, thread)
	}
	key := threadKey{run, thread}
	s.mu.Lock()
	own := s.own[key]
	if own == nil {
		own = &ownThread{}
		s.own[key] = own
	}
	s.mu.Unlock()

	own.mu.Lock()
	defer own.mu.Unlock()
	switch {
	case !own.read:
		own.info, err = flow.InspectThread(ctx, s.base, run, thread)
	case own.info.Status != "completed":
		own.info, err = flow.RefreshThread(ctx, s.base, run, own.info)
	}
	own.read = err == nil
	return own.info, err
}

// headers returns the header of every thread of a run with recorded history.
func (s *inspectionStore) headers(ctx context.Context, run string) (map[string]flow.ThreadInfo, error) {
	threads, err := s.ListThreads(ctx, run)
	if err != nil {
		return nil, err
	}
	out := make(map[string]flow.ThreadInfo, len(threads))
	for _, th := range threads {
		if out[th], err = s.header(ctx, run, th); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// jobHeader reads on in a job history and returns the header of one of its threads.
func (s *inspectionStore) jobHeader(ctx context.Context, name, thread string) (flow.ThreadInfo, error) {
	s.mu.Lock()
	j := s.jobs[name]
	s.mu.Unlock()
	if j == nil {
		return flow.NewThreadInfo(thread), nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	err := s.scanJob(ctx, name, j.next, recordBatch, func(e flow.EventAt) bool {
		id := e.Event.GetThreadId()
		info, ok := j.threads[id]
		if !ok {
			info = flow.NewThreadInfo(id)
		}
		info.Add(e)
		j.threads[id] = info
		j.next = e.Offset + 1
		return true
	})
	if err != nil {
		return flow.ThreadInfo{}, err
	}
	if info, ok := j.threads[thread]; ok {
		return info, nil
	}
	return flow.NewThreadInfo(thread), nil
}

// locate reports where a thread's events live, and whether it is known at all.
func (s *inspectionStore) locate(ctx context.Context, run, thread string) (where string, known bool, err error) {
	place, _, err := s.index(ctx)
	if err != nil {
		return "", false, err
	}
	if place[run] == nil {
		return "", false, nil
	}
	where, known = place[run][thread]
	return where, known, nil
}

func (s *inspectionStore) Begin(ctx context.Context, run, thread string) (flow.Tx, error) {
	return s.base.Begin(ctx, run, thread)
}

func (s *inspectionStore) Follow(ctx context.Context, name string, from int64, yield func(flow.EventAt) bool) error {
	return s.base.Follow(ctx, name, from, yield)
}

func (s *inspectionStore) Read(ctx context.Context, run, thread string, offset int64, n int) ([]flow.EventAt, error) {
	where, known, err := s.locate(ctx, run, thread)
	if err != nil {
		return nil, err
	}
	if known && where != "" {
		return s.readJobThread(ctx, where, thread, offset, n)
	}
	return s.base.Read(ctx, run, thread, offset, n)
}

func (s *inspectionStore) Events(ctx context.Context, run, thread string) ([]*protos.Event, error) {
	where, _, err := s.locate(ctx, run, thread)
	if err != nil {
		return nil, err
	}
	if where == "" {
		return s.base.Events(ctx, run, thread)
	}
	at, err := s.readJobThread(ctx, where, thread, 0, math.MaxInt)
	if err != nil {
		return nil, err
	}
	out := make([]*protos.Event, len(at))
	for i, e := range at {
		out[i] = e.Event
	}
	return out, nil
}

func (s *inspectionStore) Drop(ctx context.Context, run, thread string) error {
	where, known, err := s.locate(ctx, run, thread)
	if err != nil {
		return err
	}
	if known && where != "" {
		return nil // a job history is not the inspector's to drop
	}
	return s.base.Drop(ctx, run, thread)
}

// ListRuns implements [flow.Lister].
func (s *inspectionStore) ListRuns(ctx context.Context) ([]string, error) {
	_, runs, err := s.index(ctx)
	if err != nil {
		return nil, err
	}
	return runs, nil
}

// ListThreads implements [flow.Lister].
func (s *inspectionStore) ListThreads(ctx context.Context, run string) ([]string, error) {
	place, _, err := s.index(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(place[run]))
	for thread := range place[run] {
		out = append(out, thread)
	}
	slices.Sort(out)
	return out, nil
}

// readJobThread returns up to n of one thread's events at or after offset in a
// job's combined history stream, each with its offset there. Offsets are sparse
// per thread; paging by the last offset plus one carries on scanning. Mirrors
// historyStore.Read.
func (s *inspectionStore) readJobThread(ctx context.Context, name, thread string, offset int64, n int) ([]flow.EventAt, error) {
	var out []flow.EventAt
	if n <= 0 {
		return nil, nil
	}
	err := s.scanJob(ctx, name, max(0, offset), min(n, recordBatch), func(e flow.EventAt) bool {
		if e.Event.GetThreadId() == thread {
			out = append(out, e)
		}
		return len(out) < n
	})
	return out, err
}

// scanJob yields a job history's events from offset from on until yield returns
// false or the history ends, reading batch events at a time. A history that is gone, or being reclaimed, reads
// as ended.
func (s *inspectionStore) scanJob(ctx context.Context, name string, from int64, batch int, yield func(flow.EventAt) bool) error {
	ok, err := flow.StreamExists(ctx, s.client, name)
	if err != nil {
		return fmt.Errorf("wings: look for history %s: %w", name, err)
	}
	if !ok {
		return nil
	}
	st, err := s.openEvents(name)
	if errors.Is(err, commitlog.ErrCommitLogDeleted) {
		return nil
	}
	if err != nil {
		return err
	}
	for {
		recs, err := st.Read(ctx, from, batch)
		if errors.Is(err, commitlog.ErrCommitLogDeleted) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("wings: read history %s: %w", name, err)
		}
		if len(recs) == 0 {
			return nil
		}
		for _, r := range recs {
			from = r.Offset + 1
			if !yield(flow.EventAt{Event: r.Record, Offset: r.Offset}) {
				return nil
			}
		}
	}
}
