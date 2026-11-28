package flow_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

// consumer receives everything on a shared channel and returns the sum. The
// handle arrives in its input, the way a work function on a worker would get
// it.
type feed struct {
	Values flow.Reader[int] `json:"values"`
}

var consumer = flow.Define(func(ctx flow.Context, in feed) (int, error) {
	total := 0
	for {
		v, ok, err := in.Values.Recv(ctx)
		if err != nil {
			return 0, err
		}
		if !ok {
			return total, nil
		}
		total += v
	}
}, flow.WithName("test.consumer"))

// sharedRuns is an executor that runs each call as a run of its own on the
// same store, the way a worker does — so a channel in the input really
// crosses from one run to another over the store's streams.
type sharedRuns struct {
	store flow.Store
}

func (e sharedRuns) Invoke(ctx context.Context, name string, payload []byte) ([]byte, error) {
	o := flow.OriginFrom(ctx)
	return flow.RunCall(ctx, "child:"+o.Key(), name, payload,
		flow.WithStore(e.store), flow.WithExecutor(e), flow.Once())
}

// THE POINT: a channel handed to another run in a call's input carries values
// between the two runs, and what was sent before the handle left goes too.
func TestAChannelReachesAnotherRun(t *testing.T) {
	store := flow.NewMemStore()
	var got int
	err := flow.Run(t.Context(), "parent", func(ctx flow.Context) error {
		r, w := ctx.NewChannel[int](flow.WithCapacity(1))
		if err := w.Send(ctx, 1); err != nil { // before the channel is shared
			return err
		}
		fut := ctx.Go(consumer, feed{Values: r})
		for _, v := range []int{2, 3, 4} {
			if err := w.Send(ctx, v); err != nil {
				return err
			}
		}
		if err := w.Close(ctx); err != nil {
			return err
		}
		var err error
		got, err = fut.Await(ctx)
		return err
	}, flow.WithStore(store), flow.WithExecutor(sharedRuns{store}))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got != 10 {
		t.Fatalf("the other run received a total of %d, want 10", got)
	}
}

type writeFeed struct {
	Values flow.Writer[int] `json:"values"`
}

// writerProducer is handed only the send side: it can send and close, not receive.
var writerProducer = flow.Define(func(ctx flow.Context, in writeFeed) (int, error) {
	for i := 1; i <= 3; i++ {
		if err := in.Values.Send(ctx, i*10); err != nil {
			return 0, err
		}
	}
	return 3, in.Values.Close(ctx)
}, flow.WithName("test.writerProducer"))

// THE POINT: a run handed only a Writer still delivers every value to the
// receiver, though that run drops each value's bytes once the host has them
// (it never receives, so nothing local reads them back). The receiver reads
// the values from the host's copy.
func TestAWriterOnlyRunDeliversEveryValue(t *testing.T) {
	store := flow.NewMemStore()
	var got int
	err := flow.Run(t.Context(), "reader", func(ctx flow.Context) error {
		r, w := ctx.NewChannel[int]()
		fut := ctx.Go(writerProducer, writeFeed{Values: w})
		total := 0
		for {
			v, ok, err := r.Recv(ctx)
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			total += v
		}
		if _, err := fut.Await(ctx); err != nil {
			return err
		}
		got = total
		return nil
	}, flow.WithStore(store), flow.WithExecutor(sharedRuns{store}))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got != 60 {
		t.Fatalf("the reader received a total of %d, want 60 (10+20+30)", got)
	}
}

// THE POINT: Select reads over several hosted channels the way Go selects over
// channels — readiness is a value pumped from the host, no ledger involved — so
// fan-in is N single-reader channels drained by one selecting thread, and it
// works the same whether the producers run here or on other machines.
func TestSelectReadsOverHostedChannels(t *testing.T) {
	store := flow.NewMemStore()
	var got int
	err := flow.Run(t.Context(), "fanin", func(ctx flow.Context) error {
		ar, aw := ctx.NewChannel[int]()
		br, bw := ctx.NewChannel[int]()
		fa := ctx.Go(writerProducer, writeFeed{Values: aw})
		fb := ctx.Go(writerProducer, writeFeed{Values: bw})

		total := 0
		done := [2]bool{}
		chans := [2]flow.Reader[int]{ar, br}
		for !done[0] || !done[1] {
			sel := ctx.Select()
			for i, ch := range chans {
				if done[i] {
					continue
				}
				i := i
				sel.Recv(ch, func(v int, ok bool, err error) error {
					switch {
					case err != nil:
						return err
					case !ok:
						done[i] = true // drained and closed: drop the case, like niling a channel
					default:
						total += v
					}
					return nil
				})
			}
			if err := sel.Do(ctx); err != nil {
				return err
			}
		}
		if _, err := fa.Await(ctx); err != nil {
			return err
		}
		if _, err := fb.Await(ctx); err != nil {
			return err
		}
		got = total
		return nil
	}, flow.WithStore(store), flow.WithExecutor(sharedRuns{store}))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got != 120 {
		t.Fatalf("selecting over two hosted channels received a total of %d, want 120 (60+60)", got)
	}
}

// producer sends into a channel it was handed and closes it.
var producer = flow.Define(func(ctx flow.Context, in writeFeed) (int, error) {
	for i := 1; i <= 3; i++ {
		if err := in.Values.Send(ctx, i*10); err != nil {
			return 0, err
		}
	}
	return 3, in.Values.Close(ctx)
}, flow.WithName("test.producer"))

var replayedRecv struct {
	attempts atomic.Int32
	seen     [][]int
}

// THE POINT: the receiving side of a shared channel replays like any other
// receive — a retry is handed the same values in the same order, from the
// host rather than from a sender that is long finished.
func TestAReplayedRunReceivesTheSameValuesFromASharedChannel(t *testing.T) {
	store := flow.NewMemStore()
	replayedRecv.attempts.Store(0)
	replayedRecv.seen = nil
	err := flow.Run(t.Context(), "receiver", func(ctx flow.Context) error {
		r, w := ctx.NewChannel[int]()
		fut := ctx.Go(producer, writeFeed{Values: w})
		var seen []int
		for {
			v, ok, err := r.Recv(ctx)
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			seen = append(seen, v)
		}
		if _, err := fut.Await(ctx); err != nil {
			return err
		}
		replayedRecv.seen = append(replayedRecv.seen, seen)
		if replayedRecv.attempts.Add(1) == 1 {
			return errors.New("fail once")
		}
		return nil
	}, flow.WithStore(store), flow.WithExecutor(sharedRuns{store}),
		flow.Backoff(0, 0))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(replayedRecv.seen) != 2 {
		t.Fatalf("ran %d times, want 2", len(replayedRecv.seen))
	}
	want := []int{10, 20, 30}
	for i, seen := range replayedRecv.seen {
		if len(seen) != 3 || seen[0] != want[0] || seen[1] != want[1] || seen[2] != want[2] {
			t.Fatalf("attempt %d received %v, want %v", i, seen, want)
		}
	}
}

// THE POINT: a channel is usable with only a store — every channel is
// stream-backed, and a same-run channel routes through the store's streams like a
// shared one, so no separate channel transport is configured.
func TestAChannelWorksWithJustAStore(t *testing.T) {
	const n = 3
	sum := 0
	err := flow.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		r, w := ctx.NewChannel[int]()
		for i := 1; i <= n; i++ {
			if err := w.Send(ctx, i); err != nil {
				return err
			}
		}
		if err := w.Close(ctx); err != nil {
			return err
		}
		for {
			v, ok, err := r.Recv(ctx)
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			sum += v
		}
	}, flow.WithStore(flow.NewMemStore()), flow.Once())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum != n*(n+1)/2 {
		t.Fatalf("received sum %d, want %d", sum, n*(n+1)/2)
	}
}

// takesTwoWhenTold waits to be told, then takes two values and returns their
// sum, noting when it took the first.
var takesTwoWhenTold = flow.Define(func(ctx flow.Context, in feed) (int, error) {
	select {
	case <-told.release:
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	a, _, err := in.Values.Recv(ctx)
	if err != nil {
		return 0, err
	}
	told.firstTake.Store(time.Now().UnixNano())
	b, _, err := in.Values.Recv(ctx)
	if err != nil {
		return 0, err
	}
	return a + b, nil
}, flow.WithName("test.takesTwoWhenTold"))

var told struct {
	release   chan struct{}
	firstTake atomic.Int64
}

// THE POINT: a shared channel is a channel, not a queue. Its capacity holds
// across runs: a send with no room waits for a receive in the other run to
// make some, exactly as a send between threads waits.
func TestASharedChannelHonoursItsCapacity(t *testing.T) {
	store := flow.NewMemStore()
	told.release = make(chan struct{})
	told.firstTake.Store(0)

	var secondSent time.Time
	var got int
	err := flow.Run(t.Context(), "capacity", func(ctx flow.Context) error {
		r, w := ctx.NewChannel[int](flow.WithCapacity(1))
		fut := ctx.Go(takesTwoWhenTold, feed{Values: r})
		if err := w.Send(ctx, 1); err != nil { // the one place in the buffer
			return err
		}
		time.AfterFunc(100*time.Millisecond, func() { close(told.release) })
		if err := w.Send(ctx, 2); err != nil { // no room until the other run takes one
			return err
		}
		secondSent = time.Now()
		var err error
		got, err = fut.Await(ctx)
		return err
	}, flow.WithStore(store), flow.WithExecutor(sharedRuns{store}))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got != 3 {
		t.Fatalf("the other run summed %d, want 3", got)
	}
	first := time.Unix(0, told.firstTake.Load())
	if first.IsZero() || secondSent.Before(first) {
		t.Fatalf("the second send completed at %s, before the first take at %s: the capacity was not honoured",
			secondSent.Format(time.StampMicro), first.Format(time.StampMicro))
	}
}

// THE POINT: a shared channel has one reader. Fan-out to two runs is two
// channels, each drained by its own run; the sender distributes across them and
// every value is received once, wherever the run lives.
func TestFanOutIsOneChannelPerReceiver(t *testing.T) {
	store := flow.NewMemStore()
	var totals [2]int
	err := flow.Run(t.Context(), "split", func(ctx flow.Context) error {
		r0, w0 := ctx.NewChannel[int]()
		r1, w1 := ctx.NewChannel[int]()
		ws := [2]flow.Writer[int]{w0, w1}
		first := ctx.Go(consumer, feed{Values: r0})
		second := ctx.Go(consumer, feed{Values: r1})
		for v := 1; v <= 6; v++ {
			if err := ws[(v-1)%2].Send(ctx, v); err != nil {
				return err
			}
		}
		for i := range ws {
			if err := ws[i].Close(ctx); err != nil {
				return err
			}
		}
		var err error
		if totals[0], err = first.Await(ctx); err != nil {
			return err
		}
		totals[1], err = second.Await(ctx)
		return err
	}, flow.WithStore(store), flow.WithExecutor(sharedRuns{store}))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if totals[0]+totals[1] != 21 {
		t.Fatalf("the two receivers summed %d and %d, want a total of 21", totals[0], totals[1])
	}
}

type pairFeed struct {
	A flow.Reader[int] `json:"a"`
	B flow.Reader[int] `json:"b"`
}

// selectSum selects over two channels handed to it from another run until both
// close, and returns the sum.
var selectSum = flow.Define(func(ctx flow.Context, in pairFeed) (int, error) {
	total := 0
	open := []flow.Reader[int]{in.A, in.B}
	for len(open) > 0 {
		sel := ctx.Select()
		shut := -1
		for i, ch := range open {
			sel.Recv(ch, func(v int, ok bool, err error) error {
				if !ok {
					shut = i
				}
				total += v
				return err
			})
		}
		if err := sel.Do(ctx); err != nil {
			return 0, err
		}
		if shut >= 0 {
			open = append(open[:shut], open[shut+1:]...)
		}
	}
	return total, nil
}, flow.WithName("test.selectSum"))

// THE POINT: a select in a run that was handed the channels — the reader on
// another worker — takes the reader's side and is sent the values, as a plain
// receive there would be.
func TestSelectReadsChannelsHandedFromAnotherRun(t *testing.T) {
	store := flow.NewMemStore()
	var got int
	err := flow.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		ar, aw := ctx.NewChannel[int]()
		br, bw := ctx.NewChannel[int]()
		sum := ctx.Go(selectSum, pairFeed{A: ar, B: br})
		fa := ctx.Go(writerProducer, writeFeed{Values: aw})
		fb := ctx.Go(writerProducer, writeFeed{Values: bw})
		for _, f := range []*flow.Future[int]{fa, fb} {
			if _, err := f.Await(ctx); err != nil {
				return err
			}
		}
		var err error
		got, err = sum.Await(ctx)
		return err
	}, flow.WithStore(store), flow.WithExecutor(sharedRuns{store}))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got != 120 {
		t.Fatalf("the selecting reader received a total of %d, want 120 (60+60)", got)
	}
}

// THE POINT: a channel's reader and writer can attach to one run's state in
// either order; when the writer's handle attaches first, the reader that follows
// still gets the value pump, and so the writer's values.
func TestReaderStartedBeforeWriterGetsValues(t *testing.T) {
	store := flow.NewMemStore()
	for range 5 {
		var got int
		err := flow.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
			ar, aw := ctx.NewChannel[int]()
			sum := ctx.Go(consumer, feed{Values: ar})
			fa := ctx.Go(writerProducer, writeFeed{Values: aw})
			if _, err := fa.Await(ctx); err != nil {
				return err
			}
			var err error
			got, err = sum.Await(ctx)
			return err
		}, flow.WithStore(store), flow.WithExecutor(sharedRuns{store}))
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if got != 60 {
			t.Fatalf("the reader received a total of %d, want 60 (10+20+30)", got)
		}
	}
}
