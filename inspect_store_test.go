package wings

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

// THE POINT: a job that is moved keeps a history per attempt; on settle the
// abandoned attempts' histories go, and so would the kept one — but
// RetainHistory keeps it, so a moved thread's execution is still inspectable.
func TestRetainHistoryKeepsAMovedThreadsHistory(t *testing.T) {
	movedRecv.attempts.Store(0)
	movedRecv.release = make(chan struct{})
	t.Cleanup(func() { close(movedRecv.release) })

	c := start(t, Config{Target: InProcess(), Workers: 2, Concurrency: 1, RetainHistory: true})
	run := flow.NewName()
	err := c.Run(t.Context(), run, func(ctx flow.Context) error {
		r, w := ctx.NewChannel[int]()
		fut := ctx.Go(receivesThenStalls, feed{Values: r})
		for _, v := range []int{7, 8, 9, 10, 11} {
			if err := w.Send(ctx, v); err != nil {
				return err
			}
		}
		if err := w.Close(ctx); err != nil {
			return err
		}
		_, err := fut.Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if n := movedRecv.attempts.Load(); n != 2 {
		t.Fatalf("the function ran %d times, want 2: once stalled, once moved", n)
	}

	client, err := c.sharedClient()
	if err != nil {
		t.Fatalf("shared client: %v", err)
	}
	store := newInspectionStore(client)
	ctx := context.Background()

	info, err := flow.InspectThread(ctx, store, run, "main.0")
	if err != nil {
		t.Fatalf("InspectThread: %v", err)
	}
	if info.Fn != "test.receivesThenStalls" {
		t.Fatalf("moved thread's history was not retained; fn=%q status=%q", info.Fn, info.Status)
	}
	if info.Attempts < 1 {
		t.Fatalf("retained history is not the moved attempt's; attempts=%d, want >= 1", info.Attempts)
	}
	page, err := flow.ReadEvents(ctx, store, run, "main.0", 0, 100)
	if err != nil {
		t.Fatalf("ReadEvents: %v", err)
	}
	recvs := 0
	for _, e := range page.Events {
		if e.Kind == "recv" {
			recvs++
		}
	}
	if recvs == 0 {
		t.Fatalf("moved thread surfaced no recv events; got %d events", len(page.Events))
	}
}

// THE POINT: a thread forked onto a worker keeps its history on a job stream,
// not a coordinator flow.thread stream, so the plain store shows only main. The
// inspection store reads the job histories back into the run's fork tree, so a
// finished run's forked threads — what they ran and the events they recorded —
// are all inspectable. A returned job's history is otherwise reclaimed as the run
// goes, so this keeps it with RetainHistory, which is what the inspector wants.
func TestInspectionStoreSurfacesForkedThreads(t *testing.T) {
	c := start(t, Config{Target: InProcess(), Workers: 2, Concurrency: 2, RetainHistory: true})

	run := flow.NewName()
	err := c.Run(t.Context(), run, func(ctx flow.Context) error {
		r, w := ctx.NewChannel[int]()
		producer := ctx.Go(counts, writeFeed{Values: w, Count: 4})
		consumer := ctx.Go(sums, feed{Values: r})
		if _, err := producer.Await(ctx); err != nil {
			return err
		}
		_, err := consumer.Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	client, err := c.sharedClient()
	if err != nil {
		t.Fatalf("shared client: %v", err)
	}
	store := newInspectionStore(client)
	ctx := context.Background()

	threads, err := store.ListThreads(ctx, run)
	if err != nil {
		t.Fatalf("ListThreads: %v", err)
	}
	// main runs in the coordinator; the two forks ran as jobs on workers.
	for _, want := range []string{"main", "main.0", "main.1"} {
		if !slices.Contains(threads, want) {
			t.Fatalf("thread %q not surfaced; got %v", want, threads)
		}
	}

	headers, err := flow.InspectRunHeaders(ctx, store, run)
	if err != nil {
		t.Fatalf("InspectRunHeaders: %v", err)
	}
	fn := map[string]string{}
	for _, h := range headers {
		fn[h.ID] = h.Fn
		if h.Parent == "" && h.ID != "main" {
			t.Fatalf("forked thread %q has no parent", h.ID)
		}
	}
	// The forked threads carry the function they ran, read from the job history's
	// RunStart — which is exactly what makes the fork tree meaningful.
	forks := []string{fn["main.0"], fn["main.1"]}
	if !slices.Contains(forks, "test.counts") || !slices.Contains(forks, "test.sums") {
		t.Fatalf("forked threads ran %v, want test.counts and test.sums", forks)
	}

	// The producer's events are readable from its job history, not just its
	// header: four sends and a close.
	producer := "main.0"
	if fn["main.0"] != "test.counts" {
		producer = "main.1"
	}
	page, err := flow.ReadEvents(ctx, store, run, producer, 0, 100)
	if err != nil {
		t.Fatalf("ReadEvents: %v", err)
	}
	sends := 0
	for _, e := range page.Events {
		if e.Kind == "send" {
			sends++
		}
	}
	if sends == 0 {
		t.Fatalf("producer thread %q surfaced no send events; got %d events", producer, len(page.Events))
	}
}

// readsStore counts the events read of each offset.
type readsStore struct {
	flow.Store
	reads map[int64]int
}

func (s *readsStore) count(got []flow.EventAt, err error) ([]flow.EventAt, error) {
	for _, e := range got {
		s.reads[e.Offset]++
	}
	return got, err
}

func (s *readsStore) Read(ctx context.Context, run, thread string, offset int64, n int) ([]flow.EventAt, error) {
	return s.count(s.Store.Read(ctx, run, thread, offset, n))
}

func (s *readsStore) Tail(ctx context.Context, run, thread string, n int) ([]flow.EventAt, error) {
	return s.count(s.Store.(flow.Tailer).Tail(ctx, run, thread, n))
}

// THE POINT: following a run does not read again what it already read of a
// thread still running, whose events can be hundreds of megabytes each.
func TestARunningThreadsHeaderReadsOnlyWhatWasAdded(t *testing.T) {
	c := start(t, Config{Target: InProcess(), Workers: 1, CommitInterval: -1})
	client, err := c.sharedClient()
	if err != nil {
		t.Fatalf("shared client: %v", err)
	}
	store := newInspectionStore(client)
	reads := &readsStore{Store: store.base, reads: map[int64]int{}}
	store.base = reads

	run := flow.NewName()
	header := func() flow.ThreadInfo {
		info, err := store.header(t.Context(), run, flow.MainThread)
		if err != nil {
			t.Fatalf("header: %v", err)
		}
		return info
	}
	err = c.Run(t.Context(), run, func(ctx flow.Context) error {
		for i := range 60 {
			if _, err := ctx.Effect(func() ([]byte, error) { return []byte{byte(i)}, nil }); err != nil {
				return err
			}
			if i < 30 {
				continue
			}
			if i == 30 {
				header()
				clear(reads.reads)
			}
			if info := header(); info.Status != "running" {
				t.Errorf("status %q while it runs", info.Status)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !eventually(t, 10*time.Second, func() bool { return header().Status == "completed" }) {
		t.Fatalf("the header never showed the run completed: %+v", header())
	}
	if len(reads.reads) < 20 {
		t.Fatalf("only %d events were read of those added", len(reads.reads))
	}
	for offset, n := range reads.reads {
		if n > 1 {
			t.Errorf("the event at %d was read %d times", offset, n)
		}
	}
	want, err := flow.InspectThread(t.Context(), store, run, flow.MainThread)
	if err != nil {
		t.Fatalf("InspectThread: %v", err)
	}
	if got := header(); got != want {
		t.Fatalf("followed to %+v, want %+v", got, want)
	}
}
