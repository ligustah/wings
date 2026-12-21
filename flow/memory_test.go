package flow

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"google.golang.org/protobuf/proto"

	"github.com/ligustah/wings/flow/protos"
)

// feedStore is a [Store] whose value-stream Follow hands the reader's pump a fixed
// run of value items and then idles, counting how many the pump actually took
// (yield returned true). The pump's prefetch gate blocks yield when the buffer is
// full, so fed stops climbing there until the reader drains. Every other method is
// a no-op: the test drives only the value pump.
type feedStore struct {
	items     []*protos.ChannelItem
	fed       int32
	following int32 // value-stream follows running
}

func (s *feedStore) Begin(context.Context, string, string) (Tx, error) { return nopTx{}, nil }
func (s *feedStore) Read(context.Context, string, string, int64, int) ([]EventAt, error) {
	return nil, nil
}
func (s *feedStore) Events(context.Context, string, string) ([]*protos.Event, error) {
	return nil, nil
}
func (s *feedStore) Drop(context.Context, string, string) error { return nil }
func (s *feedStore) Follow(ctx context.Context, name string, from int64, yield func(EventAt) bool) error {
	if !strings.HasPrefix(name, ChannelValuePrefix) {
		<-ctx.Done() // the consume stream never carries anything in this test
		return ctx.Err()
	}
	atomic.AddInt32(&s.following, 1)
	defer atomic.AddInt32(&s.following, -1)
	for i := int(from); i < len(s.items); i++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		ev := &protos.Event{Payload: protos.PackEventPayload(s.items[i])}
		if !yield(EventAt{Event: ev, Offset: int64(i)}) {
			return nil
		}
		atomic.AddInt32(&s.fed, 1)
	}
	<-ctx.Done()
	return ctx.Err()
}

// nopTx is a transaction that persists nothing, for tests that drive a pump and
// never read history back.
type nopTx struct{}

func (nopTx) Append(context.Context, *protos.Event) error           { return nil }
func (nopTx) AppendTo(context.Context, string, *protos.Event) error { return nil }
func (nopTx) Commit(context.Context) error                          { return nil }
func (nopTx) Flush(context.Context) error                           { return nil }

func heldData(cs *chanState) int {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	n := 0
	for _, it := range cs.items {
		if it.data != nil {
			n++
		}
	}
	return n
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// blockStore is a Store whose every Follow blocks until its context ends,
// counting how many are running so a test can watch pumps start and stop.
type blockStore struct{ running atomic.Int32 }

func (s *blockStore) Begin(context.Context, string, string) (Tx, error) { return nopTx{}, nil }
func (s *blockStore) Read(context.Context, string, string, int64, int) ([]EventAt, error) {
	return nil, nil
}
func (s *blockStore) Events(context.Context, string, string) ([]*protos.Event, error) {
	return nil, nil
}
func (s *blockStore) Drop(context.Context, string, string) error { return nil }
func (s *blockStore) Follow(ctx context.Context, _ string, _ int64, _ func(EventAt) bool) error {
	s.running.Add(1)
	defer s.running.Add(-1)
	<-ctx.Done()
	return ctx.Err()
}

// THE POINT: retiring a channel stops its pumps at once, without ending the run's
// other channels — so a run that creates channels in a call and lets them retire
// does not hold a pump goroutine per channel for its whole life.
func TestChanStateRetireStopsPumps(t *testing.T) {
	cs := newChanState(1)
	store := &blockStore{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cs.activate(ctx, store, "run/ch", modeBoth)
	cs.follow()
	waitFor(t, "both pumps to start", func() bool { return store.running.Load() == 2 })

	cs.retire()
	waitFor(t, "both pumps to stop after retire", func() bool { return store.running.Load() == 0 })

	if ctx.Err() != nil {
		t.Fatal("retire cancelled the run's context, not just the channel's pumps")
	}
}

// THE POINT: a writer of an unbounded channel does not follow the reader's
// consume reports, since its sends never wait on room.
func TestAnUnboundedChannelsWriterFollowsNoConsumes(t *testing.T) {
	cs := newChanState(unbounded)
	store := &blockStore{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cs.activate(ctx, store, "run/ch", modeWrite)
	time.Sleep(50 * time.Millisecond)
	if n := store.running.Load(); n != 0 {
		t.Fatalf("%d pumps follow an unbounded channel this run only writes", n)
	}
}

// discardTx persists nothing it is handed — like a real store that has serialized
// the event to disk and no longer holds the Go object. It leaves only what
// threadState itself keeps in memory, so a memory test sees that alone.
type discardTx struct{ st *discardStore }

func (tx discardTx) Append(context.Context, *protos.Event) error           { tx.st.n++; return nil }
func (tx discardTx) AppendTo(context.Context, string, *protos.Event) error { return nil }
func (tx discardTx) Commit(context.Context) error                          { return nil }
func (tx discardTx) Flush(context.Context) error                           { return nil }

type discardStore struct{ n int }

func (s *discardStore) Begin(context.Context, string, string) (Tx, error) { return discardTx{s}, nil }
func (s *discardStore) Read(context.Context, string, string, int64, int) ([]EventAt, error) {
	return nil, nil
}
func (s *discardStore) Events(context.Context, string, string) ([]*protos.Event, error) {
	return nil, nil
}
func (s *discardStore) Drop(context.Context, string, string) error { return nil }
func (s *discardStore) Follow(ctx context.Context, _ string, _ int64, _ func(EventAt) bool) error {
	<-ctx.Done()
	return ctx.Err()
}

// THE POINT: an unbounded channel's Send never blocks, so a sender is never
// parked (and so never unloaded, which would replay its whole job). One thread
// sends many values before receiving any — on a bounded or unbuffered channel
// the first send would block forever.
func TestUnboundedChannelSendNeverBlocks(t *testing.T) {
	const n = 5000
	err := Run(context.Background(), "unbounded", func(c Context) error {
		r, w := c.NewChannel[int]()
		for i := 0; i < n; i++ {
			if err := w.Send(c, i); err != nil {
				return err
			}
		}
		if err := w.Close(c); err != nil {
			return err
		}
		sum := 0
		for {
			v, ok, err := r.Recv(c)
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			sum += v
		}
		if want := n * (n - 1) / 2; sum != want {
			t.Errorf("drained sum %d, want %d", sum, want)
		}
		return nil
	}, WithStore(NewMemStore()))
	if err != nil {
		t.Fatalf("run: %v", err)
	}
}

// THE POINT: a consumed channel item drops its value, so a drained channel does
// not hold its whole traffic in memory (the second in-memory copy). The pump
// delivers the value (viaPump), which is the only put that keeps the bytes.
func TestChanStateConsumeDropsItemData(t *testing.T) {
	cs := newChanState(4)
	item := cs.put(context.Background(), "main", 0, []byte("payload"), true)
	if item.data == nil {
		t.Fatalf("a pump-delivered value should keep its bytes for the reader")
	}
	cs.consume(item)
	if item.data != nil {
		t.Fatalf("consume left %d bytes on the item; a received value should be dropped", len(item.data))
	}
}

// THE POINT: a drained channel does not keep its received items. The queue is
// pruned of consumed items, so a long drain neither walks an ever-growing list
// (quadratic) nor holds a wave's worth of item structs.
func TestChanStatePrunesReceivedItems(t *testing.T) {
	cs := newChanState(unbounded)
	const n = 5000
	for i := 0; i < n; i++ {
		it := cs.put(context.Background(), "main", uint64(i), []byte("x"), true)
		it.taken = true
		cs.consume(it)
	}
	cs.mu.Lock()
	held := len(cs.items)
	cs.mu.Unlock()
	if held > 256 {
		t.Fatalf("queue held %d items after receiving %d; received items are not pruned", held, n)
	}
}

// THE POINT: find is answered from the byKey index, and the index holds exactly
// the queued items — prune drops an entry with its item, so a drain does not leak
// a map entry per item, and a dedup lookup stays O(1) over a wave's worth of sends.
func TestChanStateFindIndexTracksItems(t *testing.T) {
	cs := newChanState(unbounded)
	const n = 5000
	for i := 0; i < n; i++ {
		cs.put(context.Background(), "main", uint64(i), []byte("x"), true)
	}
	cs.mu.Lock()
	for i := 0; i < n; i++ {
		if cs.find("main", uint64(i)) == nil {
			cs.mu.Unlock()
			t.Fatalf("find missed queued item %d", i)
		}
	}
	if len(cs.byKey) != len(cs.items) {
		idx, items := len(cs.byKey), len(cs.items)
		cs.mu.Unlock()
		t.Fatalf("index holds %d entries, queue holds %d; they must track", idx, items)
	}
	cs.mu.Unlock()

	for i := 0; i < n; i++ {
		it := cs.find("main", uint64(i))
		it.taken = true
		cs.consume(it)
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if len(cs.byKey) != len(cs.items) {
		t.Fatalf("after draining: index holds %d entries, queue holds %d; prune leaks index entries", len(cs.byKey), len(cs.items))
	}
}

// THE POINT: a send keeps only the value's identity — the bytes are on the value
// stream — so a channel's traffic is not held twice in memory. The pump fills the
// bytes back when it reads them off the stream, and a replayed send dedupes to the
// placeholder the first one queued.
func TestChanStateSendKeepsIdentityNotBytes(t *testing.T) {
	cs := newChanState(unbounded)

	it := cs.put(context.Background(), "w/main", 0, []byte("payload"), false)
	if it.data != nil {
		t.Fatalf("a send kept %d bytes; its value is on the stream, not in memory", len(it.data))
	}
	if again := cs.put(context.Background(), "w/main", 0, []byte("payload"), false); again != it {
		t.Fatalf("a replayed send was not deduped to the queued item")
	}

	// The pump delivers the bytes off the stream, filling the placeholder.
	filled := cs.put(context.Background(), "w/main", 0, []byte("payload"), true)
	if filled != it {
		t.Fatalf("the pump queued a fresh item instead of filling the placeholder")
	}
	if it.data == nil {
		t.Fatalf("the pump did not fill the placeholder's bytes for the reader")
	}
}

// THE POINT: the reader's pump holds only a bounded prefetch in memory. A sender
// races far ahead on an unbounded channel, but the pump stops pulling from the
// stream at the window and leaves the backlog there — yet still delivers every
// value once the reader drains, in order.
func TestChanStatePumpBoundsPrefetch(t *testing.T) {
	cs := newChanState(unbounded)

	const n = channelPrefetch * 4
	items := make([]*protos.ChannelItem, n)
	for i := range items {
		items[i] = &protos.ChannelItem{From: "w/main", Seq: uint64(i), Data: []byte("x")}
	}
	store := &feedStore{items: items}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cs.activate(ctx, store, "run/ch", modeRead)

	// It fills to the window and stops — the whole stream is not mirrored in.
	waitFor(t, "the prefetch window to fill", func() bool { return heldData(cs) >= channelPrefetch })
	time.Sleep(50 * time.Millisecond) // a broken gate would overrun in this window
	if h := heldData(cs); h > channelPrefetch {
		t.Fatalf("the pump buffered %d value items, want at most %d", h, channelPrefetch)
	}
	if fed := atomic.LoadInt32(&store.fed); fed > channelPrefetch {
		t.Fatalf("the pump pulled %d values from the stream, want at most %d before the reader drains", fed, channelPrefetch)
	}

	// Draining opens places; the pump advances and eventually delivers them all, in
	// order, never holding more than the window at once.
	for got := 0; got < n; {
		cs.mu.Lock()
		var next *chanItem
		for _, it := range cs.items {
			if it.data != nil && !it.consumed {
				next = it
				break
			}
		}
		cs.mu.Unlock()
		if next == nil {
			waitFor(t, "the pump to deliver the next value", func() bool { return heldData(cs) > 0 })
			continue
		}
		if next.seq != uint64(got) {
			t.Fatalf("received value %d out of order: seq %d", got, next.seq)
		}
		next.taken = true
		cs.consume(next)
		got++
		if h := heldData(cs); h > channelPrefetch {
			t.Fatalf("mid-drain the pump held %d value items, want at most %d", h, channelPrefetch)
		}
	}
	waitFor(t, "the pump to finish the stream", func() bool { return atomic.LoadInt32(&store.fed) == n })
}

// THE POINT: the read-ahead is bounded in bytes as well as count, so a channel of
// large values holds one at a time however far its reader is behind, and still
// delivers every value in order.
func TestChanStatePumpBoundsPrefetchBytes(t *testing.T) {
	for _, size := range []int{1 << 20, channelPrefetchBytes + 1} {
		cs := newChanState(unbounded)
		const n = 12
		items := make([]*protos.ChannelItem, n)
		for i := range items {
			items[i] = &protos.ChannelItem{From: "w/main", Seq: uint64(i), Data: make([]byte, size)}
		}
		store := &feedStore{items: items}
		ctx, cancel := context.WithCancel(context.Background())
		cs.activate(ctx, store, "run/ch", modeRead)

		limit := max(channelPrefetchBytes, size)
		waitFor(t, "the prefetch to fill", func() bool { return heldBytes(cs) > 0 })
		time.Sleep(50 * time.Millisecond)
		if h := heldBytes(cs); h > limit {
			t.Fatalf("values of %d bytes: the pump held %d bytes, want at most %d", size, h, limit)
		}
		for got := 0; got < n; {
			cs.mu.Lock()
			var next *chanItem
			for _, it := range cs.items {
				if it.data != nil && !it.consumed {
					next = it
					break
				}
			}
			cs.mu.Unlock()
			if next == nil {
				waitFor(t, "the pump to deliver the next value", func() bool { return heldData(cs) > 0 })
				continue
			}
			if next.seq != uint64(got) {
				t.Fatalf("received value %d out of order: seq %d", got, next.seq)
			}
			next.taken = true
			cs.consume(next)
			got++
			if h := heldBytes(cs); h > limit {
				t.Fatalf("values of %d bytes: mid-drain the pump held %d bytes, want at most %d", size, h, limit)
			}
		}
		cancel()
	}
}

// THE POINT: a reader's pump stops following a channel once it has read the
// close, so a run that makes channels without returning does not keep a follow
// running for each until it ends.
func TestChanStatePumpEndsAtTheClose(t *testing.T) {
	cs := newChanState(unbounded)
	store := &feedStore{items: []*protos.ChannelItem{
		{From: "w/main", Seq: 0, Data: []byte("x")},
		{Closed: true},
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cs.activate(ctx, store, "run/ch", modeRead)
	waitFor(t, "the pump to stop following the closed channel", func() bool {
		cs.mu.Lock()
		closed := cs.closed
		cs.mu.Unlock()
		return closed && atomic.LoadInt32(&store.following) == 0
	})
}

// THE POINT: a run that only sends on a channel, its reader elsewhere, holds none
// of the values: reading its own sends back would keep each until the run ends.
func TestASentOnlyChannelHoldsNoValues(t *testing.T) {
	err := Run(context.Background(), "sender", func(c Context) error {
		_, w := c.NewChannel[[]byte]()
		for range 3 {
			if err := w.Send(c, make([]byte, 1<<20)); err != nil {
				return err
			}
		}
		cs := threadFrom(c).run.channel(w.Name())
		deadline := time.Now().Add(200 * time.Millisecond)
		for time.Now().Before(deadline) {
			if h := heldBytes(cs); h > 0 {
				return Permanent(fmt.Errorf("the sender holds %d bytes of its own sends", h))
			}
			time.Sleep(5 * time.Millisecond)
		}
		return nil
	}, WithStore(NewMemStore()))
	if err != nil {
		t.Fatal(err)
	}
}

// heldBytes is how many value bytes the channel's queue holds.
func heldBytes(cs *chanState) int {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	n := 0
	for _, it := range cs.items {
		n += len(it.data)
	}
	return n
}

// THE POINT: a live thread does not keep the values it records. Its history is
// persisted and replayed from the store, so holding it in memory only grew the
// heap for the run's whole life (the coordinator memory issue).
func TestRunDoesNotRetainRecordedValues(t *testing.T) {
	const n, size = 3000, 8192 // ~24 MB of recorded payload

	store := &discardStore{}

	var m runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m)
	before := m.HeapAlloc

	// Measured inside the body, while the thread is still live and holding its
	// history — the leak is during the run, and the threadState is gone once Run
	// returns.
	var grew int64
	err := Run(context.Background(), "effects", func(c Context) error {
		for i := 0; i < n; i++ {
			if _, err := c.Effect(func() ([]byte, error) {
				b := make([]byte, size)
				for j := range b {
					b[j] = byte(i + j) // varied, so the codec cannot compress it away
				}
				return b, nil
			}); err != nil {
				return err
			}
		}
		runtime.GC()
		runtime.ReadMemStats(&m)
		grew = int64(m.HeapAlloc) - int64(before)
		return nil
	}, WithStore(store))
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if store.n < n {
		t.Fatalf("recorded %d events, want at least %d", store.n, n)
	}

	if grew > int64(n*size/4) {
		t.Fatalf("the run held %d bytes mid-run after recording %d values of %d bytes (%.0f%% of the payload); "+
			"recorded values are being kept in memory", grew, n, size, 100*float64(grew)/float64(n*size))
	}
}

// THE POINT: a value the stream carries twice is received once, even when its
// first copy was taken and pruned before the second arrived.
func TestChanStateDropsARepeatAfterPrune(t *testing.T) {
	cs := newChanState(unbounded)
	ctx := context.Background()

	first := cs.put(ctx, "run/main.1", 0, []byte("a"), true)
	first.taken = true
	cs.consume(first)
	cs.mu.Lock()
	cs.prune()
	cs.mu.Unlock()

	if again := cs.put(ctx, "run/main.1", 0, []byte("a"), true); again != nil {
		t.Fatal("a repeat of a pruned value was queued again")
	}
	if next := cs.put(ctx, "run/main.1", 1, []byte("b"), true); next == nil {
		t.Fatal("the sender's next value was dropped")
	}
	if other := cs.put(ctx, "run/main.2", 0, []byte("c"), true); other == nil {
		t.Fatal("another sender's first value was dropped")
	}
}

// weighedStore hands out copies of a store's events and watches which of them
// are still held.
type weighedStore struct {
	Store
	read []weak.Pointer[protos.Event]
}

func (s *weighedStore) Read(ctx context.Context, run, thread string, offset int64, n int) ([]EventAt, error) {
	evs, err := s.Store.Read(ctx, run, thread, offset, n)
	for i := range evs {
		evs[i].Event = proto.Clone(evs[i].Event).(*protos.Event)
		s.read = append(s.read, weak.Make(evs[i].Event))
	}
	return evs, err
}

func (s *weighedStore) held() int {
	runtime.GC()
	n := 0
	for _, p := range s.read {
		if p.Value() != nil {
			n++
		}
	}
	return n
}

// THE POINT: a resumed run lets go of its history as replay passes it, so one
// that runs on for days after a restart does not hold every result it replayed.
func TestReplayLetsGoOfTheHistoryItHasPassed(t *testing.T) {
	const steps = 200
	store := &weighedStore{Store: NewMemStore()}
	stop := errors.New("stop")
	body := func(end func() error) func(Context) error {
		return func(ctx Context) error {
			for i := range steps {
				got, err := ctx.Effect(func() (int, error) { return i, nil })
				if err != nil {
					return err
				}
				if got != i {
					return fmt.Errorf("step %d replayed as %d", i, got)
				}
			}
			return end()
		}
	}
	if err := Run(t.Context(), "r", body(func() error { return stop }), WithStore(store), Once()); !errors.Is(err, stop) {
		t.Fatalf("first run: %v, want it stopped", err)
	}

	store.read = nil
	held := -1
	if err := Run(t.Context(), "r", body(func() error { held = store.held(); return nil }), WithStore(store), Once()); err != nil {
		t.Fatal(err)
	}
	if len(store.read) < steps {
		t.Fatalf("the resume read %d events, want at least %d", len(store.read), steps)
	}
	// The last event passed may still be on a stack.
	if held > 5 {
		t.Fatalf("%d of %d replayed events are still held once replay is past them", held, len(store.read))
	}
}
