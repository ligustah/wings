package wings

import (
	"context"
	"errors"
	"fmt"
	"github.com/ligustah/durable_streams/broker/embed"
	"github.com/ligustah/durable_streams/dsclient"
	"github.com/ligustah/wings/flow/protos"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

// feed is a consumer's input carrying the receive side of a channel: the handle
// travels, the values follow through the cluster.
type feed struct {
	Values flow.Reader[int] `json:"values"`
}

// writeFeed is a producer's input carrying the send side of a channel.
type writeFeed struct {
	Values flow.Writer[int] `json:"values"`
	Count  int              `json:"count,omitempty"`
}

// sums receives everything on the channel it was handed and returns the total.
var sums = flow.Define(func(ctx flow.Context, in feed) (int, error) {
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
}, flow.WithName("test.sums"))

// counts sends 1..Count on the channel it was handed, then closes it.
var counts = flow.Define(func(ctx flow.Context, in writeFeed) (int, error) {
	for i := 1; i <= in.Count; i++ {
		if err := in.Values.Send(ctx, i); err != nil {
			return 0, err
		}
	}
	return in.Count, in.Values.Close(ctx)
}, flow.WithName("test.counts"))

// spreadFeed hands a producer the send sides of several channels.
type spreadFeed struct {
	Outs  []flow.Writer[int] `json:"outs"`
	Count int                `json:"count"`
}

// spreads sends 1..Count across its channels, each to whichever can take it
// first, then closes them all.
var spreads = flow.Define(func(ctx flow.Context, in spreadFeed) (int, error) {
	for v := 1; v <= in.Count; v++ {
		sel := ctx.Select()
		for _, w := range in.Outs {
			sel.Send(w, v, func(err error) error { return err })
		}
		if err := sel.Do(ctx); err != nil {
			return 0, err
		}
	}
	for _, w := range in.Outs {
		if err := w.Close(ctx); err != nil {
			return 0, err
		}
	}
	return in.Count, nil
}, flow.WithName("test.spreads"))

// THE POINT: a sender on a worker, selecting over bounded channels read on
// another machine, sees the reader's consume reports and keeps sending. A select
// stays loaded, so without them it would wait forever once each channel held one.
func TestABoundedSelectingSenderOnAWorkerSeesRemoteConsumes(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 1})
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	const n = 20
	got := 0
	err := c.Run(ctx, flow.NewName(), func(ctx flow.Context) error {
		r0, w0 := ctx.NewChannel[int](flow.WithCapacity(1))
		r1, w1 := ctx.NewChannel[int](flow.WithCapacity(1))
		fut := ctx.Go(spreads, spreadFeed{Outs: []flow.Writer[int]{w0, w1}, Count: n})
		open := []flow.Reader[int]{r0, r1}
		for len(open) > 0 {
			sel := ctx.Select()
			shut := -1
			for i, r := range open {
				sel.Recv(r, func(v int, more bool, err error) error {
					if more {
						got += v
					} else {
						shut = i
					}
					return err
				})
			}
			if err := sel.Do(ctx); err != nil {
				return err
			}
			if shut >= 0 {
				open = append(open[:shut], open[shut+1:]...)
			}
		}
		_, err := fut.Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if want := n * (n + 1) / 2; got != want {
		t.Fatalf("the workflow summed %d, want %d", got, want)
	}
}

// THE POINT: a bounded channel whose sender is the coordinator — the channel's
// host — frees its buffer as the reader consumes, so the sender keeps going well
// past the capacity rather than deadlocking. The reader's consume reports reach
// the host's own buffer accounting over the consume stream (see linkStreams);
// were the host's link to follow the value stream instead, it would only re-see
// its own values, never free a place, and the second send would block forever.
func TestACoordinatorSenderOnABoundedChannelFreesAsTheReaderConsumes(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	const n = 20
	c := start(t, Config{Target: LocalProcess(), Workers: 1, Concurrency: 1})

	var got int
	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		r, w := ctx.NewChannel[int](flow.WithCapacity(1))
		consumer := ctx.Go(sums, feed{Values: r})
		for i := 1; i <= n; i++ {
			if err := w.Send(ctx, i); err != nil {
				return err
			}
		}
		if err := w.Close(ctx); err != nil {
			return err
		}
		var err error
		got, err = consumer.Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if want := n * (n + 1) / 2; got != want {
		t.Fatalf("the consumer summed %d, want %d", got, want)
	}
}

// THE POINT: a finished run's channel data is reclaimed. A forked activity's
// channels go as it returns, and once the run completes — so it will never resume
// and replay receives from them — whatever is left goes too, rather than being
// kept for the cluster's life.
func TestASettledJobsChannelOutboxIsDropped(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 2, Concurrency: 1})

	var got int
	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		r, w := ctx.NewChannel[int]()
		producer := ctx.Go(counts, writeFeed{Values: w, Count: 5})
		consumer := ctx.Go(sums, feed{Values: r})
		if _, err := producer.Await(ctx); err != nil {
			return err
		}
		var err error
		got, err = consumer.Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got != 15 {
		t.Fatalf("consumer summed %d, want 15", got)
	}

	// Every channel's data streams — its value and consume streams — go once the
	// run completes: its forked activities' as each returns, whatever is left at the
	// run's end (forgetRun). A completed run will not resume, so nothing reads them.
	deadline := time.Now().Add(30 * time.Second)
	for {
		if channelDataStreams(t, c) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after the run completed, %d channel data streams remain; not all reclaimed", channelDataStreams(t, c))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// THE POINT: retiring a channel stops the goroutines folding its value and
// consume streams and clears their bookkeeping, rather than leaving a fold
// spinning on the dropped stream for the cluster's life. Once the run completes
// and its channels are reclaimed, the relay folds nothing.
func TestARetiredChannelStopsFolding(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 2, Concurrency: 1})

	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		r, w := ctx.NewChannel[int]()
		producer := ctx.Go(counts, writeFeed{Values: w, Count: 5})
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

	// Reclaim is async (forgetRun retires the run's channels off the caller), so poll:
	// each retire cancels the fold goroutines and clears folded/folding.
	deadline := time.Now().Add(30 * time.Second)
	for {
		folded, folding := foldingSizes(c)
		if folded == 0 && folding == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after the run completed, the relay still tracks %d folded / %d folding streams; a retired channel's fold was left behind", folded, folding)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// THE POINT: a closed channel stops being folded while its run goes on, so a long
// run that makes a channel per task does not keep two folds per channel polling
// until it ends.
func TestAClosedChannelStopsFoldingBeforeItsRunEnds(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 2, Concurrency: 1})

	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		r, w := ctx.NewChannel[int]()
		producer := ctx.Go(counts, writeFeed{Values: w, Count: 5})
		consumer := ctx.Go(sums, feed{Values: r})
		if _, err := producer.Await(ctx); err != nil {
			return err
		}
		if _, err := consumer.Await(ctx); err != nil {
			return err
		}
		deadline := time.Now().Add(30 * time.Second)
		for folds := foldGoroutines(); folds > 0; folds = foldGoroutines() {
			if time.Now().After(deadline) {
				return flow.Permanent(fmt.Errorf("%d folds still run on the closed channel", folds))
			}
			time.Sleep(200 * time.Millisecond)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// THE POINT: the relay records each channel it sees closed, so a coordinator
// after it need not open the channel to learn so.
func TestTheRelayRecordsTheChannelsItSeesClosed(t *testing.T) {
	const channels = 16
	// Every send commits at once: the body then waits outside flow, which would
	// hold a coalesced tail back.
	c := start(t, Config{Target: InProcess(), CommitInterval: -1})
	sent := make(chan struct{})
	go c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		for range channels {
			_, w := ctx.NewChannel[int]()
			if err := w.Send(ctx, 1); err != nil {
				return err
			}
			if err := w.Close(ctx); err != nil {
				return err
			}
		}
		close(sent)
		<-ctx.Done()
		return ctx.Err()
	})
	<-sent
	waitFor(t, "the relay to record every channel closed", func() bool { return len(knownClosedKeys(c)) == channels })
	c.relay.mu.Lock()
	if n := len(c.relay.cursors); n != 0 {
		t.Errorf("%d fold cursors kept for closed channels", n)
	}
	c.relay.mu.Unlock()
	c.closedChans.flush()
	recs, err := c.closedChans.latest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != channels {
		t.Fatalf("%d channels are recorded closed, want %d", len(recs), channels)
	}
}

// THE POINT: a coordinator restarted on a long run's data does not reopen the
// channels recorded closed: a run leaves thousands, and opening them all at once
// exhausts the coordinator's threads.
func TestARestartedCoordinatorDoesNotReopenClosedChannels(t *testing.T) {
	const channels = 16
	dir := t.TempDir()
	first, err := Start(t.Context(), Config{Target: InProcess(), Dir: dir})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	client, err := first.sharedClient()
	if err != nil {
		t.Fatal(err)
	}
	var closed []string
	for i := range channels {
		id := fmt.Sprintf("old-run_main_ch%d", i)
		for _, name := range []string{chanValues(id), chanconsPrefix + streamPart(id)} {
			if err := ensureStream(t.Context(), client, name); err != nil {
				t.Fatal(err)
			}
		}
		closed = append(closed, chanStreamFor(id))
		first.closedChans.put(closedChannel{Key: chanStreamFor(id)})
	}
	if err := first.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	c, err := Start(t.Context(), Config{Target: InProcess(), Dir: dir})
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer c.Stop(context.Background())
	waitFor(t, "the restarted relay to list the channels", func() bool { return closedChannels(c) == channels })
	c.relay.mu.Lock()
	defer c.relay.mu.Unlock()
	for name := range c.relay.folded {
		o, _ := parseOutput(name)
		if slices.Contains(closed, chanPrefix+o.Name) {
			t.Fatalf("the restarted coordinator reopened %s, of a channel recorded closed", name)
		}
	}
}

// THE POINT: a restarted coordinator carries on folding an open channel from
// where its predecessor got to, rather than re-reading every value since the
// channel opened: a long run's weights channels hold gigabytes.
func TestARestartedCoordinatorFoldsOpenChannelsFromWhereItGotTo(t *testing.T) {
	const sent = 5
	dir := t.TempDir()
	cfg := Config{Target: InProcess(), Dir: dir, CommitInterval: -1}
	first, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	go first.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		_, w := ctx.NewChannel[int]()
		for i := range sent {
			if err := w.Send(ctx, i); err != nil {
				return err
			}
		}
		<-ctx.Done()
		return ctx.Err()
	})
	var cur foldCursor
	waitFor(t, "the fold to record it has every value", func() bool {
		first.relay.mu.Lock()
		defer first.relay.mu.Unlock()
		for _, c := range first.relay.cursors {
			if strings.HasPrefix(c.Stream, chanvalPrefix) && c.Count == sent {
				cur = c
				return true
			}
		}
		return false
	})
	// Counts the fold could only know from the cursor, not by re-reading.
	cur.Count += 100
	first.foldCursors.put(cur)
	first.foldCursors.flush()
	abandon(t, first)

	c, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer c.Stop(context.Background())
	waitFor(t, "the restarted relay to count from the cursor", func() bool {
		c.relay.mu.Lock()
		rc := c.relay.channels[cur.Key]
		c.relay.mu.Unlock()
		if rc == nil {
			return false
		}
		_, values, _ := rc.counts()
		return values == sent+100
	})
}

// THE POINT: a coordinator restarted on channels it has no record of opens them
// at a pace, not all at once: thousands of logs opened together exhaust its
// threads with their first checkpoint writes.
func TestARestartedCoordinatorPacesTheChannelsItOpens(t *testing.T) {
	const channels = 128
	dir := t.TempDir()
	first, err := Start(t.Context(), Config{Target: InProcess(), Dir: dir})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	client, err := first.sharedClient()
	if err != nil {
		t.Fatal(err)
	}
	for i := range channels {
		if err := ensureStream(t.Context(), client, chanValues(fmt.Sprintf("old-run_main_ch%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := first.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	c, err := Start(t.Context(), Config{Target: InProcess(), Dir: dir})
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer c.Stop(context.Background())
	waitFor(t, "the restarted relay to fold a channel", func() bool { return foldedStreams(c) > 0 })
	if n := foldedStreams(c); n > channels/2 {
		t.Fatalf("%d of %d channels were opened at once", n, channels)
	}
	waitFor(t, "the restarted relay to fold every channel", func() bool { return foldedStreams(c) == channels })
}

// foldedStreams is how many streams the relay has started folding.
func foldedStreams(c *Cluster) int {
	c.relay.mu.Lock()
	defer c.relay.mu.Unlock()
	return len(c.relay.folded)
}

// knownClosedKeys is the keys of the channels the relay has recorded closed.
func knownClosedKeys(c *Cluster) []string {
	c.relay.mu.Lock()
	defer c.relay.mu.Unlock()
	var keys []string
	for key := range c.relay.closedKeys {
		keys = append(keys, key)
	}
	return keys
}

// closedChannels is how many channels the relay has seen closed.
func closedChannels(c *Cluster) int {
	c.relay.mu.Lock()
	chans := make([]*relayChannel, 0, len(c.relay.channels))
	for _, rc := range c.relay.channels {
		chans = append(chans, rc)
	}
	c.relay.mu.Unlock()
	n := 0
	for _, rc := range chans {
		if closed, _, _ := rc.counts(); closed {
			n++
		}
	}
	return n
}

// foldGoroutines is how many goroutines are folding a channel stream.
func foldGoroutines() int {
	var b strings.Builder
	pprof.Lookup("goroutine").WriteTo(&b, 2)
	return strings.Count(b.String(), "wings.(*Cluster).foldChannel.func")
}

// foldingSizes snapshots how many streams the relay is folding, under its lock.
func foldingSizes(c *Cluster) (folded, folding int) {
	r := c.relay
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.folded), len(r.folding)
}

// pushesTotal is how many channel pushes, values and consumes, are set up across every worker, under
// Cluster.mu.
func pushesTotal(c *Cluster) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, w := range c.workers {
		n += len(w.pushes) + len(w.consumePushes)
	}
	return n
}

// THE POINT: a channel pushed onto a reader's worker stops being pushed when the
// channel retires — the mirror is cancelled and its bookkeeping cleared, rather
// than left copying a deleted stream onto the worker for the worker's whole life.
func TestARetiredChannelStopsPushing(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 2, Concurrency: 1})

	done := make(chan error, 1)
	go func() {
		done <- c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
			r, w := ctx.NewChannel[int]()
			producer := ctx.Go(counts, writeFeed{Values: w, Count: 5})
			consumer := ctx.Go(sumsSlow, feed{Values: r})
			if _, err := producer.Await(ctx); err != nil {
				return err
			}
			_, err := consumer.Await(ctx)
			return err
		})
	}()

	// The slow consumer keeps its worker draining long enough to see the push set up.
	deadline := time.Now().Add(30 * time.Second)
	for pushesTotal(c) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no channel push was ever set up; the test cannot show it is torn down")
		}
		time.Sleep(100 * time.Millisecond)
	}

	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}

	// Retirement (forgetRun) cancels the push and clears its entry.
	deadline = time.Now().Add(30 * time.Second)
	for {
		if pushesTotal(c) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after the run completed, %d channel pushes are still set up; a retired channel's push was left behind", pushesTotal(c))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// sumsSlow receives everything on its channel and returns the total, pausing
// between receives so its worker can be killed while it is partway through —
// leaving some receives recorded and the rest still to come.
var sumsSlow = flow.Define(func(ctx flow.Context, in feed) (int, error) {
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
		time.Sleep(300 * time.Millisecond)
	}
}, flow.WithName("test.sumsSlow"))

// THE POINT: received values live on a side stream apart from the history, and a
// job that moves carries both — so a receiver killed partway through replays the
// receives it had recorded by reading their values back from the side stream
// hydrated onto the new worker, then takes the rest from the channel.
func TestAMovedReceiverReplaysItsRecordedValues(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 1, Concurrency: 2})

	var got int
	done := make(chan error, 1)
	go func() {
		done <- c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
			r, w := ctx.NewChannel[int]()
			producer := ctx.Go(counts, writeFeed{Values: w, Count: 5})
			consumer := ctx.Go(sumsSlow, feed{Values: r})
			if _, err := producer.Await(ctx); err != nil {
				return err
			}
			var err error
			got, err = consumer.Await(ctx)
			return err
		})
	}()

	// Let the receiver record a couple of values, then kill the worker it is on.
	time.Sleep(700 * time.Millisecond)
	victim := firstWorker(t, c)
	if victim.proc == nil {
		t.Fatal("expected a local worker with a process to kill")
	}
	if err := victim.proc.Kill(); err != nil {
		t.Fatalf("kill worker: %v", err)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("the run never finished after the receiver's worker was killed; its recorded values were not replayed")
	}
	if got != 15 {
		t.Fatalf("the moved receiver summed %d, want 15; a replay read the wrong values back", got)
	}
}

// fanSum creates a channel of its own, hands it to a producer and a consumer it
// forks, and returns the total. The channel is created on the worker running
// fanSum, not the coordinator — a worker-created shared channel.
var fanSum = flow.Define(func(ctx flow.Context, _ struct{}) (int, error) {
	r, w := ctx.NewChannel[int]()
	producer := ctx.Go(counts, writeFeed{Values: w, Count: 5})
	consumer := ctx.Go(sums, feed{Values: r})
	if _, err := producer.Await(ctx); err != nil {
		return 0, err
	}
	return consumer.Await(ctx)
}, flow.WithName("test.fanSum"))

// reclaimHold gates a workflow open after a forked activity has finished, so a
// test can observe that activity's channel being reclaimed before the run ends.
var reclaimHold struct{ release chan struct{} }

var heldOpen = flow.Define(func(ctx flow.Context, _ struct{}) (int, error) {
	select {
	case <-reclaimHold.release:
	case <-ctx.Done():
	}
	return 0, nil
}, flow.WithName("test.heldOpen"))

// THE POINT: a channel is reclaimed when the activity that created it returns,
// not only when the whole run ends — so a long run of short activities does not
// accumulate their channel data. fanSum creates and drains a channel and
// returns; its stream is gone while the run is still held open on another thread.
func TestAnActivitysChannelIsReclaimedWhenItReturns(t *testing.T) {
	reclaimHold.release = make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(reclaimHold.release) }) }
	t.Cleanup(release)

	c := start(t, Config{Target: InProcess(), Workers: 2, Concurrency: 4})

	var got int
	done := make(chan error, 1)
	go func() {
		done <- c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
			var err error
			if got, err = ctx.Go(fanSum, struct{}{}).Await(ctx); err != nil {
				return err
			}
			// Hold the run open: fanSum has returned and its channel should be
			// reclaimed while this waits.
			_, err = ctx.Go(heldOpen, struct{}{}).Await(ctx)
			return err
		})
	}()

	// fanSum's channel streams should be reclaimed while the run is still held open
	// on heldOpen — proof the reclamation is per-activity, not only per-run.
	deadline := time.Now().Add(30 * time.Second)
	reclaimed := false
	for time.Now().Before(deadline) {
		if channelDataStreams(t, c) == 0 {
			reclaimed = true
			break
		}
		select {
		case err := <-done:
			t.Fatalf("run finished before the channel was seen reclaimed mid-run: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
	if !reclaimed {
		t.Fatalf("fanSum's channel stream was not reclaimed while the run was still open")
	}

	release()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got != 15 {
		t.Fatalf("fanSum returned %d, want 15", got)
	}
}

// THE POINT: a call that ran in place lets go of the channels it created when it
// returns: the coordinator stops following them while the run goes on. Their
// streams stay until the run is over, since a resumed run enters the call again
// and its receives read their values back; then they are reclaimed.
func TestAnInPlaceCallsChannelsAreLetGoWhenItReturnsAndReclaimedWithTheRun(t *testing.T) {
	for _, tc := range []struct {
		name string
		call func(flow.Context, struct{}) (int, error)
	}{
		{"forked receiver", fanSum},
		{"caller receives", recvFan},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reclaimHold.release = make(chan struct{})
			var once sync.Once
			release := func() { once.Do(func() { close(reclaimHold.release) }) }
			t.Cleanup(release)

			c := start(t, Config{Target: InProcess(), Workers: 2, Concurrency: 4})

			var got int
			returned := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				done <- c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
					var err error
					if got, err = tc.call(ctx, struct{}{}); err != nil {
						return err
					}
					close(returned)
					_, err = ctx.Go(heldOpen, struct{}{}).Await(ctx)
					return err
				})
			}()
			select {
			case <-returned:
			case err := <-done:
				t.Fatalf("run ended before the call returned: %v", err)
			case <-time.After(30 * time.Second):
				t.Fatal("the call never returned")
			}
			if !eventually(t, 20*time.Second, func() bool { return channelFolds(c) == 0 }) {
				t.Fatalf("the coordinator still follows %d channel streams of the returned call", channelFolds(c))
			}
			if n := channelDataStreams(t, c); n == 0 {
				t.Fatal("the returned call's channel streams are gone while the run, which may resume, is open")
			}

			release()
			if err := <-done; err != nil {
				t.Fatalf("Run: %v", err)
			}
			if got != 15 {
				t.Fatalf("the call returned %d, want 15", got)
			}
			if !eventually(t, 20*time.Second, func() bool { return channelDataStreams(t, c) == 0 }) {
				t.Fatalf("%d channel streams outlived the run", channelDataStreams(t, c))
			}
		})
	}
}

// recvFan forks a producer and receives on its own thread, like the trainer's
// Train where main receives the boards' sends. Called directly, the receiver is
// the run's own thread, so the channel is the coordinator's own rather than a
// forked job's.
var recvFan = flow.Define(func(ctx flow.Context, _ struct{}) (int, error) {
	r, w := ctx.NewChannel[int]()
	prod := ctx.Go(counts, writeFeed{Values: w, Count: 5})
	total := 0
	for {
		v, ok, err := r.Recv(ctx)
		if err != nil {
			return 0, err
		}
		if !ok {
			break
		}
		total += v
	}
	if _, err := prod.Await(ctx); err != nil {
		return 0, err
	}
	return total, nil
}, flow.WithName("test.recvFan"))

// channelFolds is how many channel streams the coordinator's relay follows.
func channelFolds(c *Cluster) int {
	c.relay.mu.Lock()
	defer c.relay.mu.Unlock()
	return len(c.relay.folding)
}

func streamsWithPrefix(t *testing.T, c *Cluster, prefix string) int {
	t.Helper()
	client, err := c.sharedClient()
	if err != nil {
		t.Fatalf("shared client: %v", err)
	}
	names, err := client.ListStreams(t.Context())
	if err != nil {
		t.Fatalf("list streams: %v", err)
	}
	n := 0
	for _, s := range names {
		if strings.HasPrefix(s, prefix) {
			n++
		}
	}
	return n
}

// channelDataStreams counts a channel's durable streams still on shared storage:
// the value and consume streams that hold its data. A reclaimed channel leaves
// neither, so this is what a reclaim test waits to reach zero.
func channelDataStreams(t *testing.T, c *Cluster) int {
	t.Helper()
	return streamsWithPrefix(t, c, chanvalPrefix) +
		streamsWithPrefix(t, c, chanconsPrefix)
}

// THE POINT: RetainChannelData keeps a returned activity's channel data — the
// value and consume streams that hold the one copy of its values — for replaying
// it step by step while debugging, rather than dropping it when the activity returns.
func TestRetainChannelDataKeepsReturnedValues(t *testing.T) {
	c := start(t, Config{Target: InProcess(), Workers: 2, Concurrency: 4, RetainChannelData: true})

	var got int
	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		var err error
		got, err = ctx.Go(fanSum, struct{}{}).Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got != 15 {
		t.Fatalf("fanSum returned %d, want 15", got)
	}
	if channelDataStreams(t, c) == 0 {
		t.Fatal("RetainChannelData was set but the channel data was dropped anyway")
	}
}

// THE POINT: a channel a worker created (not the coordinator) is attributed to
// its run by the name of its data streams, so the run's completion reclaims it the
// same way it does the coordinator's own channels.
func TestAWorkerCreatedChannelStreamIsReclaimed(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 2, Concurrency: 2})

	var got int
	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		var err error
		got, err = ctx.Go(fanSum, struct{}{}).Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got != 15 {
		t.Fatalf("fanSum returned %d, want 15", got)
	}

	deadline := time.Now().Add(30 * time.Second)
	for {
		data := channelDataStreams(t, c)
		if data == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d channel data streams remain after the run completed; the worker-created channel was not reclaimed", data)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// THE POINT: a closed channel stops being pushed to the workers that use it once
// they have it all, though the run that made it goes on: a long-lived run makes
// a channel an epoch, and each push left running holds a goroutine and a reader.
func TestAClosedChannelStopsBeingPushed(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 2, Concurrency: 1, CommitInterval: -1})
	done := make(chan struct{})
	ran := make(chan error, 1)
	go func() {
		ran <- c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
			r, w := ctx.NewChannel[int]()
			summed := ctx.Go(sums, feed{Values: r})
			for _, v := range []int{1, 2, 3} {
				if err := w.Send(ctx, v); err != nil {
					return err
				}
			}
			if err := w.Close(ctx); err != nil {
				return err
			}
			if _, err := summed.Await(ctx); err != nil {
				return err
			}
			back, writer := ctx.NewChannel[int]()
			counted := ctx.Go(counts, writeFeed{Values: writer, Count: 3})
			for {
				_, ok, err := back.Recv(ctx)
				if err != nil {
					return err
				}
				if !ok {
					break
				}
			}
			if _, err := counted.Await(ctx); err != nil {
				return err
			}
			close(done)
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	select {
	case <-done:
	case err := <-ran:
		t.Fatalf("Run: %v", err)
	}
	if pushesTotal(c) == 0 {
		t.Fatal("no channel was pushed to a worker; the test shows nothing")
	}
	waitFor(t, "the closed channels' pushes to end", func() bool { return pushGoroutines() == 0 })
}

// pushGoroutines is how many goroutines are pushing a channel's streams to a worker.
func pushGoroutines() int {
	var b strings.Builder
	pprof.Lookup("goroutine").WriteTo(&b, 2)
	return strings.Count(b.String(), "wings.(*Cluster).subscribeChannel.func") +
		strings.Count(b.String(), "wings.(*Cluster).subscribeConsumes.func")
}

// THE POINT: a channel is shared by handing it to a call. The workflow on the
// coordinator and the function on a worker — or two functions on two workers
// — use it the way two threads would, and the values cross machines.
func TestAChannelCrossesMachines(t *testing.T) {
	for _, tc := range []struct {
		name   string
		target Target
	}{
		{"inprocess", InProcess()},
		{"local", LocalProcess()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "local" && testing.Short() {
				t.Skip("spawns child processes")
			}
			c := start(t, Config{Target: tc.target, Workers: 2, Concurrency: 1})

			t.Run("workflow to function", func(t *testing.T) {
				var got int
				err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
					r, w := ctx.NewChannel[int]()
					fut := ctx.Go(sums, feed{Values: r})
					for _, v := range []int{1, 2, 3, 4} {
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
				})
				if err != nil {
					t.Fatalf("Run: %v", err)
				}
				if got != 10 {
					t.Fatalf("the function summed %d, want 10", got)
				}
			})

			t.Run("function to workflow", func(t *testing.T) {
				var got []int
				err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
					r, w := ctx.NewChannel[int]()
					fut := ctx.Go(counts, writeFeed{Values: w, Count: 3})
					for {
						v, ok, err := r.Recv(ctx)
						if err != nil {
							return err
						}
						if !ok {
							break
						}
						got = append(got, v)
					}
					_, err := fut.Await(ctx)
					return err
				})
				if err != nil {
					t.Fatalf("Run: %v", err)
				}
				if len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 3 {
					t.Fatalf("the workflow received %v, want [1 2 3]", got)
				}
			})

			t.Run("function to function", func(t *testing.T) {
				var got int
				err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
					r, w := ctx.NewChannel[int]()
					producer := ctx.Go(counts, writeFeed{Values: w, Count: 5})
					consumer := ctx.Go(sums, feed{Values: r})
					if _, err := producer.Await(ctx); err != nil {
						return err
					}
					var err error
					got, err = consumer.Await(ctx)
					return err
				})
				if err != nil {
					t.Fatalf("Run: %v", err)
				}
				if got != 15 {
					t.Fatalf("the consumer summed %d, want 15", got)
				}
			})

			// Fan-out is N single-reader channels: each receiver has its own
			// channel, and the sender distributes across them. The totals still
			// account for every value once.
			t.Run("fan-out over two channels", func(t *testing.T) {
				var totals [2]int
				err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
					var rs [2]flow.Reader[int]
					var ws [2]flow.Writer[int]
					rs[0], ws[0] = ctx.NewChannel[int]()
					rs[1], ws[1] = ctx.NewChannel[int]()
					first := ctx.Go(sums, feed{Values: rs[0]})
					second := ctx.Go(sums, feed{Values: rs[1]})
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
				})
				if err != nil {
					t.Fatalf("Run: %v", err)
				}
				if totals[0]+totals[1] != 21 {
					t.Fatalf("the receivers summed %d and %d, want 21 in all", totals[0], totals[1])
				}
			})
		})
	}
}

var movedRecv struct {
	attempts atomic.Int32
	release  chan struct{}
}

// receivesThenStalls takes three values, reports progress — which commits
// its history — and on its first attempt goes quiet until moved. The retry
// must see the same three values, in the same order, before the rest.
var receivesThenStalls = flow.Define(func(ctx flow.Context, in feed) ([]int, error) {
	movedRecv.attempts.Add(1)
	var got []int
	for range 3 {
		v, _, err := in.Values.Recv(ctx)
		if err != nil {
			return nil, err
		}
		got = append(got, v)
	}
	if err := ctx.Heartbeat(len(got)); err != nil {
		return nil, err
	}
	if ctx.Attempt() == 0 {
		select {
		case <-movedRecv.release:
		case <-ctx.Done():
		}
		return nil, errors.New("test.receivesThenStalls: the first attempt was abandoned")
	}
	for {
		v, ok, err := in.Values.Recv(ctx)
		if err != nil {
			return nil, err
		}
		if !ok {
			return got, nil
		}
		got = append(got, v)
	}
}, flow.WithName("test.receivesThenStalls"),

	flow.WithHeartbeatTimeout(300*time.Millisecond))

// THE POINT: a moved function replays its receives from the channel's
// durable record, on a worker that never saw the sender, and gets exactly
// what its predecessor got.
func TestAMovedFunctionReplaysItsReceives(t *testing.T) {
	movedRecv.attempts.Store(0)
	movedRecv.release = make(chan struct{})
	t.Cleanup(func() { close(movedRecv.release) })

	c := start(t, Config{Target: InProcess(), Workers: 2, Concurrency: 1})
	var got []int
	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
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
		var err error
		got, err = fut.Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := []int{7, 8, 9, 10, 11}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	if n := movedRecv.attempts.Load(); n != 2 {
		t.Fatalf("the function ran %d times, want 2: once stalled, once moved", n)
	}
}

// THE POINT: a push is settled once its mirror has copied everything the shared
// stream holds, judged from offsets alone; reading a channel's values back to
// look for its close moved megabytes per check over the worker's link.
func TestAPushIsSettledOnceItsMirrorCaughtUp(t *testing.T) {
	open := func() *dsclient.Client {
		b, err := embed.StartInProcess(embed.InProcessConfig{Dir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = b.Close() })
		return dsclient.Wrap(b.Client())
	}
	shared, worker := open(), open()
	ctx := t.Context()
	if err := ensureStream(ctx, shared, "values"); err != nil {
		t.Fatal(err)
	}
	src, err := eventStream[*protos.Event](shared, "values")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.Append(ctx, []*protos.Event{{}, {}}); err != nil {
		t.Fatal(err)
	}
	push := dsclient.MirrorSpec{From: shared, Source: "values", Dest: "values", Group: "push", Create: true}
	if caughtUp(ctx, worker, push) {
		t.Fatal("a push that has copied nothing is settled")
	}
	mctx, stop := context.WithCancel(ctx)
	defer stop()
	go func() { _ = worker.RunMirror(mctx, push.Group, push) }()
	waitFor(t, "the push to catch up", func() bool { return caughtUp(ctx, worker, push) })
}
