package flow

import (
	"context"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ligustah/wings/flow/protos"
)

// Read-only inspection of a run's recorded history, for a UI or a debugging
// tool. Inspect decodes the event log a Store holds into plain values; nothing
// here runs or changes a run.

const threadStreamPrefix = "flow.thread."

// ThreadStreamPrefix is the prefix every [ThreadStream] name carries; a stream
// whose name starts with it holds one thread's history.
const ThreadStreamPrefix = threadStreamPrefix

// ThreadStream is the stream name [NewStore] keeps one thread's history under.
func ThreadStream(run, thread string) string { return streamName(run, thread) }

// MainThread is the id of a run body's own thread; forked threads have derived ids.
const MainThread = mainThread

var threadPattern = regexp.MustCompile(`^main(\.\d+)*$`)

// ParseThreadStream is the inverse of [ThreadStream]: it splits a thread stream
// name back into its run and thread, or reports ok false for a name that is not
// one. For enumerating a store's runs and threads by listing stream names.
func ParseThreadStream(name string) (run, thread string, ok bool) {
	rest, ok := strings.CutPrefix(name, threadStreamPrefix)
	if !ok {
		return "", "", false
	}
	// The thread is the suffix matching main(\.\d+)*; the run is what precedes
	// it. Tested at each boundary so a run that itself contains ".main" splits
	// at the real thread, since a thread has only digits after "main".
	for i := range len(rest) {
		if rest[i] != '.' {
			continue
		}
		if cand := rest[i+1:]; threadPattern.MatchString(cand) {
			return rest[:i], cand, true
		}
	}
	return "", "", false
}

// Lister is an optional [Store] capability: enumerating the runs and threads
// that have recorded history, so inspection can discover what to read without
// being handed a thread list. A store that does not implement it can still be
// inspected by passing threads to [Inspect] explicitly.
type Lister interface {
	// ListRuns names the runs with recorded history, sorted.
	ListRuns(ctx context.Context) ([]string, error)
	// ListThreads names the threads of a run with recorded history, sorted.
	ListThreads(ctx context.Context, run string) ([]string, error)
}

// Tailer is an optional [Store] capability: reading a thread's most recent
// events without decoding its whole history. A status that lives at the tail —
// the last RunEnd — is then cheap to read for every run in a list.
type Tailer interface {
	// Tail returns up to the last n events of a thread, oldest first, each with
	// its offset. Fewer than n (including none) means the history is shorter.
	Tail(ctx context.Context, run, thread string, n int) ([]EventAt, error)
}

// statusWindow is how many events from the tail Status reads to find the last
// RunEnd. A thread's terminal or suspended RunEnd is its last recorded event
// (nothing is appended after it until the next attempt's RunStart), so a small
// window catches it; a running thread has none and reads as running.
const statusWindow = 8

// headWindow is how many events from the head InspectThread reads to find the
// RunStart that names a thread's function. The first attempt's RunStart is the
// thread's first event, so a small window catches it.
const headWindow = 4

// Status reports a thread's current status — the status of its last RunEnd, or
// "running" if it has not ended — reading only the tail when store is a [Tailer]
// and the whole history otherwise. For a run list that needs each run's status
// but not its events.
func Status(ctx context.Context, store Store, run, thread string) (string, error) {
	tail, err := tailEvents(ctx, store, run, thread, statusWindow)
	if err != nil {
		return "", err
	}
	info := NewThreadInfo(thread)
	for _, e := range tail {
		info.Add(e)
	}
	return info.Status, nil
}

// ThreadInfo is a thread's header without its events: what it runs and how it
// stands, read from the ends of its history rather than the whole of it.
type ThreadInfo struct {
	ID       string `json:"id"`
	Parent   string `json:"parent,omitempty"`
	Fn       string `json:"fn,omitempty"`
	Status   string `json:"status"`
	Attempts uint64 `json:"attempts"`
	// Start is when the thread's history begins and Last its latest recorded
	// event: when it ended, for a thread that has.
	Start time.Time `json:"start,omitzero"`
	Last  time.Time `json:"last,omitzero"`
	// End is the offset after the thread's latest event: where [ReadEvents]
	// picks up what is recorded next.
	End int64 `json:"end"`
}

// NewThreadInfo returns the header of a thread with nothing recorded yet.
func NewThreadInfo(id string) ThreadInfo {
	info := ThreadInfo{ID: id, Status: "running"}
	if i := strings.LastIndex(id, "."); i >= 0 {
		info.Parent = id[:i]
	}
	return info
}

// Add folds the thread's next event into its header.
func (t *ThreadInfo) Add(e EventAt) {
	ev := e.Event
	at := ev.GetTimestamp().AsTime()
	if t.Start.IsZero() {
		t.Start = at
	}
	t.Last = at
	t.End = e.Offset + 1
	t.Attempts = max(t.Attempts, ev.GetAttempt())
	if start := ev.GetRunStart(); start != nil {
		t.Status = "running"
		if t.Fn == "" {
			t.Fn = start.GetFunction()
		}
	}
	if end := ev.GetRunEnd(); end != nil {
		if s := statusName(end.GetStatus()); s != "" {
			t.Status = s
		}
	}
}

// EventPage is a window of a thread's decoded events. The window starts at
// offset From and ends before Next; Done is set when it reached the end of the
// history.
type EventPage struct {
	Events []EventView `json:"events"`
	From   int64       `json:"from"`
	Next   int64       `json:"next"`
	Done   bool        `json:"done"`
}

// InspectThread reads a thread's header from the head and tail of its history,
// without decoding all of it.
func InspectThread(ctx context.Context, store Store, run, thread string) (ThreadInfo, error) {
	info := NewThreadInfo(thread)
	head, err := store.Read(ctx, run, thread, 0, headWindow)
	if err != nil {
		return ThreadInfo{}, fmt.Errorf("flow: read head of thread %s of run %s: %w", thread, run, err)
	}
	for _, e := range head {
		info.Add(e)
	}
	tail, err := tailEvents(ctx, store, run, thread, statusWindow)
	if err != nil {
		return ThreadInfo{}, err
	}
	for _, e := range tail {
		if e.Offset >= info.End {
			info.Add(e)
		}
	}
	return info, nil
}

// RefreshThread returns a header [InspectThread] gave earlier brought up to date
// with what was recorded since, reading none of the events it already covers.
func RefreshThread(ctx context.Context, store Store, run string, info ThreadInfo) (ThreadInfo, error) {
	added, err := store.Read(ctx, run, info.ID, info.End, statusWindow)
	if err != nil {
		return ThreadInfo{}, fmt.Errorf("flow: read thread %s of run %s at %d: %w", info.ID, run, info.End, err)
	}
	if len(added) == statusWindow {
		tail, err := tailEvents(ctx, store, run, info.ID, statusWindow)
		if err != nil {
			return ThreadInfo{}, err
		}
		added = append(added, tail...)
	}
	for _, e := range added {
		if e.Offset >= info.End {
			info.Add(e)
		}
	}
	return info, nil
}

// InspectRunHeaders lists a run's threads with their headers but not their
// events, reading only the ends of each thread's history. The store must
// implement [Lister].
func InspectRunHeaders(ctx context.Context, store Store, run string) ([]ThreadInfo, error) {
	l, ok := store.(Lister)
	if !ok {
		return nil, fmt.Errorf("flow: store %T cannot enumerate threads", store)
	}
	threads, err := l.ListThreads(ctx, run)
	if err != nil {
		return nil, err
	}
	out := make([]ThreadInfo, 0, len(threads))
	for _, th := range threads {
		info, err := InspectThread(ctx, store, run, th)
		if err != nil {
			return nil, err
		}
		out = append(out, info)
	}
	return out, nil
}

// pageBatch is how many events are held decoded at a time while a page is put
// together: a page keeps only a short form of each, and one can be hundreds of
// megabytes.
const pageBatch = 16

// readBatches yields up to n of a thread's events from offset from on until yield
// returns false, and reports how many it yielded.
func readBatches(ctx context.Context, store Store, run, thread string, from int64, n int, yield func(EventAt) bool) (int, error) {
	read := 0
	for read < n {
		batch, err := store.Read(ctx, run, thread, from, min(pageBatch, n-read))
		if err != nil {
			return read, err
		}
		if len(batch) == 0 {
			break
		}
		for _, e := range batch {
			if !yield(e) {
				return read, nil
			}
			read++
			from = e.Offset + 1
		}
	}
	return read, nil
}

// ReadEvents returns a page of a thread's decoded events starting at offset from,
// with a cursor (Next) to the page after it. A run's start and end are markers,
// not events: they are skipped but still advance the cursor. Read pages until
// the returned page has Done set.
func ReadEvents(ctx context.Context, store Store, run, thread string, from int64, limit int) (EventPage, error) {
	if limit <= 0 {
		limit = 200
	}
	page := EventPage{From: from, Next: from}
	read, err := readBatches(ctx, store, run, thread, from, limit, func(e EventAt) bool {
		page.add(e)
		return true
	})
	if err != nil {
		return EventPage{}, fmt.Errorf("flow: read thread %s of run %s at %d: %w", thread, run, from, err)
	}
	page.Done = read < limit
	return page, nil
}

// ReadEventsBefore returns the page of a thread's decoded events that ends
// before offset before, for reading a history backwards from its end; pass the
// page's From to read the one before it, until that is zero. It covers limit
// offsets, some of which may hold no event of the thread's.
func ReadEventsBefore(ctx context.Context, store Store, run, thread string, before int64, limit int) (EventPage, error) {
	if limit <= 0 {
		limit = 200
	}
	before = max(0, before)
	page := EventPage{From: max(0, before-int64(limit)), Next: before}
	if before == 0 {
		return page, nil
	}
	_, err := readBatches(ctx, store, run, thread, page.From, limit, func(e EventAt) bool {
		if e.Offset >= before {
			return false
		}
		page.add(e)
		return true
	})
	if err != nil {
		return EventPage{}, fmt.Errorf("flow: read thread %s of run %s before %d: %w", thread, run, before, err)
	}
	page.Next = before
	return page, nil
}

// add appends an event to the page. A run's start and end only move the cursor.
func (p *EventPage) add(e EventAt) {
	p.Next = e.Offset + 1
	if e.Event.GetRunStart() != nil || e.Event.GetRunEnd() != nil {
		return
	}
	p.Events = append(p.Events, eventView(e.Event))
}

// tailEvents returns up to the last n events of a thread, from the [Tailer]
// capability when the store has it and the whole history otherwise.
func tailEvents(ctx context.Context, store Store, run, thread string, n int) ([]EventAt, error) {
	if t, ok := store.(Tailer); ok {
		batch, err := t.Tail(ctx, run, thread, n)
		if err != nil {
			return nil, fmt.Errorf("flow: tail thread %s of run %s: %w", thread, run, err)
		}
		return batch, nil
	}
	var all []EventAt
	for from := int64(0); ; {
		batch, err := store.Read(ctx, run, thread, from, 512)
		if err != nil {
			return nil, fmt.Errorf("flow: read thread %s of run %s: %w", thread, run, err)
		}
		if len(batch) == 0 {
			return all, nil
		}
		from = batch[len(batch)-1].Offset + 1
		all = append(all, batch...)
		all = all[max(0, len(all)-n):]
	}
}

// ListRuns names the runs with recorded history in store, which must implement
// [Lister].
func ListRuns(ctx context.Context, store Store) ([]string, error) {
	l, ok := store.(Lister)
	if !ok {
		return nil, fmt.Errorf("flow: store %T cannot enumerate runs", store)
	}
	return l.ListRuns(ctx)
}

// InspectRun reads the whole recorded history of a run — every thread the store
// still holds. The store must implement [Lister]; use [Inspect] with an explicit
// thread list for one that does not.
func InspectRun(ctx context.Context, store Store, run string) (Snapshot, error) {
	l, ok := store.(Lister)
	if !ok {
		return Snapshot{}, fmt.Errorf("flow: store %T cannot enumerate threads", store)
	}
	threads, err := l.ListThreads(ctx, run)
	if err != nil {
		return Snapshot{}, err
	}
	return Inspect(ctx, store, run, threads)
}

// Snapshot is a read-only view of one run's recorded history.
type Snapshot struct {
	Run     string       `json:"run"`
	Threads []ThreadView `json:"threads"`
}

// ThreadView is one thread of a run: what it runs, how it ended, and its events
// in order.
type ThreadView struct {
	ID       string      `json:"id"`
	Parent   string      `json:"parent,omitempty"`
	Fn       string      `json:"fn,omitempty"`
	Status   string      `json:"status"`
	Attempts uint64      `json:"attempts"`
	Events   []EventView `json:"events"`
}

// EventView is one recorded event, decoded to a kind and a short human-readable
// detail.
type EventView struct {
	Seq    uint64    `json:"seq"`
	At     time.Time `json:"at"`
	Kind   string    `json:"kind"`
	Detail string    `json:"detail,omitempty"`
	// Value is the event's recorded value, formatted for display: a call or
	// effect's result, a join's child result. Text when the bytes are printable
	// UTF-8, a hex dump otherwise, capped so a large value does not flood the view.
	Value string `json:"value,omitempty"`
	Error string `json:"error,omitempty"`
}

// Inspect reads the recorded history of run from store and returns a read-only
// view of the given threads, in the order passed. The store does not enumerate
// threads itself; list them from the stream names with [ParseThreadStream]. A
// thread with no history yields an empty view rather than an error.
func Inspect(ctx context.Context, store Store, run string, threads []string) (Snapshot, error) {
	snap := Snapshot{Run: run}
	for _, th := range threads {
		events, err := store.Events(ctx, run, th)
		if err != nil {
			return Snapshot{}, fmt.Errorf("flow: read thread %s of run %s: %w", th, run, err)
		}
		snap.Threads = append(snap.Threads, threadView(th, events))
	}
	return snap, nil
}

func threadView(id string, events []*protos.Event) ThreadView {
	tv := ThreadView{ID: id, Status: "running"}
	if i := strings.LastIndex(id, "."); i >= 0 {
		tv.Parent = id[:i]
	}
	for _, ev := range events {
		if ev.GetAttempt() > tv.Attempts {
			tv.Attempts = ev.GetAttempt()
		}
		if start := ev.GetRunStart(); start != nil {
			if start.GetFunction() != "" {
				tv.Fn = start.GetFunction()
			}
			continue
		}
		if end := ev.GetRunEnd(); end != nil {
			if s := statusName(end.GetStatus()); s != "" {
				tv.Status = s
			}
			continue
		}
		tv.Events = append(tv.Events, eventView(ev))
	}
	return tv
}

func eventView(ev *protos.Event) EventView {
	v := EventView{Seq: ev.GetSerial(), At: ev.GetTimestamp().AsTime()}
	switch p := protos.UnpackEventPayload(ev).(type) {
	case *protos.CallEvent:
		v.Kind, v.Detail = "call", p.GetName()
	case *protos.ReturnEvent:
		v.Kind = "return"
		if data, err := unpackResult(p.GetResult()); err != nil {
			v.Error = err.Error()
		} else {
			v.Value = FormatProgress(data)
		}
	case *protos.ForkEvent:
		v.Kind, v.Detail = "fork", p.GetThreadId()
		if p.GetFunction() != "" {
			v.Detail += " (" + p.GetFunction() + ")"
		}
	case *protos.JoinEvent:
		v.Kind, v.Detail = "join", p.GetThreadId()
		if data, err := unpackResult(p.GetResult()); err != nil {
			v.Error = err.Error()
		} else {
			v.Value = FormatProgress(data)
		}
	case *protos.SleepEvent:
		v.Kind, v.Detail = "sleep", p.GetDuration().AsDuration().String()
	case *protos.GetTimeEvent:
		v.Kind, v.Detail = "time", p.GetTime().AsTime().Format(time.RFC3339Nano)
	case *protos.EffectEvent:
		v.Kind = "effect"
		if data, err := unpackResult(p.GetResult()); err != nil {
			v.Error = err.Error()
		} else {
			v.Value = FormatProgress(data)
		}
	case *protos.ChannelSendEvent:
		v.Kind = "send"
		switch {
		case p.GetClosed():
			v.Detail = "close " + p.GetChannel()
		case p.GetRefused():
			v.Detail = fmt.Sprintf("%s#%d refused (closed)", p.GetChannel(), p.GetSeq())
		default:
			v.Detail = fmt.Sprintf("%s#%d", p.GetChannel(), p.GetSeq())
		}
	case *protos.ChannelRecvEvent:
		v.Kind = "recv"
		if p.GetClosed() {
			v.Detail = p.GetChannel() + " closed"
		} else {
			v.Detail = fmt.Sprintf("%s from %s#%d", p.GetChannel(), p.GetFromThreadId(), p.GetFromSeq())
		}
	case *protos.SelectEvent:
		v.Kind, v.Detail = "select", fmt.Sprintf("case %d", p.GetChosen())
	case *protos.WaitInterruptedEvent:
		v.Kind, v.Detail = "interrupted", p.GetWait()
	default:
		v.Kind = protos.EventType(ev)
	}
	return v
}

const valueCap = 2048

// FormatProgress renders a checkpoint [Context.Heartbeat] recorded, for display
// the way [EventView] renders a recorded value.
func FormatProgress(b []byte) string {
	if len(b) >= 2 && b[0] == 0xFF { // the record's raw framing: marker, encoding, payload
		return formatValue(b[2:])
	}
	return formatValue(b)
}

// formatValue renders a recorded value for display: printable UTF-8 as text,
// anything else as hex, each truncated near valueCap bytes with a "… (+N bytes)"
// marker.
func formatValue(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	if printableUTF8(b) {
		if len(b) <= valueCap {
			return string(b)
		}
		cut := valueCap
		for cut > 0 && !utf8.RuneStart(b[cut]) {
			cut--
		}
		return string(b[:cut]) + fmt.Sprintf("… (+%d bytes)", len(b)-cut)
	}
	const hexCap = valueCap / 2
	if len(b) <= hexCap {
		return hex.EncodeToString(b)
	}
	return hex.EncodeToString(b[:hexCap]) + fmt.Sprintf("… (+%d bytes)", len(b)-hexCap)
}

func printableUTF8(b []byte) bool {
	if !utf8.Valid(b) {
		return false
	}
	for _, r := range string(b) {
		if r < 0x20 && r != '\t' && r != '\n' && r != '\r' {
			return false
		}
	}
	return true
}

func statusName(s protos.WorkflowStatus) string {
	switch s {
	case protos.WorkflowStatus_WORKFLOW_STATUS_COMPLETED:
		return "completed"
	case protos.WorkflowStatus_WORKFLOW_STATUS_FAILED:
		return "failed"
	case protos.WorkflowStatus_WORKFLOW_STATUS_SUSPENDED:
		return "suspended"
	case protos.WorkflowStatus_WORKFLOW_STATUS_BACKOFF:
		return "backoff"
	default:
		return ""
	}
}
