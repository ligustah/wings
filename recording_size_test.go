package wings

import (
	"context"
	"crypto/rand"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

// snapshot stands in for a board checkpoint: a few MiB of state that does not
// compress.
type snapshot struct {
	Data []byte
}

// snapshotsPerBeat is how many snapshots one heartbeat commits: 80 MiB together,
// more than one message between coordinator and worker may carry.
const snapshotsPerBeat = 20

// checkpointer records snapshotsPerBeat snapshots of mb MiB and heartbeats, as a
// long job checkpointing does. A first attempt then goes quiet, to be moved; a
// later one replays what its predecessors recorded and returns the count.
var checkpointer = flow.Define(func(ctx flow.Context, mb int) (int, error) {
	if ctx.Attempt() > 0 {
		n := 0
		for _, p := range Priors(ctx) {
			for _, err := range Replay[*snapshot](ctx, p) {
				if err != nil {
					return n, err
				}
				n++
			}
		}
		return n, nil
	}
	rec, err := Record[*snapshot](ctx, "board_ckpt")
	if err != nil {
		return 0, err
	}
	data := make([]byte, mb<<20)
	rand.Read(data)
	for range snapshotsPerBeat {
		if err := rec.Record(&snapshot{Data: data}); err != nil {
			return 0, err
		}
	}
	if err := ctx.Heartbeat("checkpointed"); err != nil {
		return 0, err
	}
	<-ctx.Done()
	return 0, ctx.Err()
}, flow.WithName("test.checkpointer"), flow.WithHeartbeatTimeout(5*time.Second))

// A heartbeat's checkpoint must reach the coordinator however large it is: one
// that cannot leaves everything the worker commits after it stranded there, until
// the worker is declared lost.
func TestABigCheckpointComesHome(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 1, Concurrency: 1})
	ctx := c.Bind(t.Context())
	go checkpointer(ctx, 4)

	waitFor(t, "the checkpoint to reach the coordinator", func() bool { return checkpointHome(t, c) })
	if got, want := c.pulledBytes.Load(), int64(snapshotsPerBeat*4<<20); got < want {
		t.Fatalf("the pull counted %d bytes received, want at least the checkpoint's %d", got, want)
	}
}

// checkpointHome reports whether the coordinator holds a whole beat of a
// checkpointer's snapshots.
func checkpointHome(t *testing.T, c *Cluster) bool {
	for _, w := range c.fleet() {
		names, err := w.client.ListStreams(t.Context())
		if err != nil {
			return false
		}
		for _, n := range names {
			if o, ok := parseOutput(n); !ok || o.Prefix != recordingPrefix {
				continue
			}
			theirs, _ := committedThrough(t.Context(), w.client, n)
			ours, _ := committedThrough(t.Context(), c.shared.Load(), n)
			if theirs >= snapshotsPerBeat-1 && ours >= theirs {
				return true
			}
		}
	}
	return false
}

// A checkpoint arriving over a link too slow to carry anything that can be stored
// within the pull watch's graces is still arriving: the worker is kept, and the pull is not
// restarted from the beginning of the transaction.
func TestASlowLinkCarryingABigCheckpointKeepsTheWorker(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	defer func(w, i, f time.Duration) { pullWatchInterval, pullInterruptGrace, pullFaultGrace = w, i, f }(
		pullWatchInterval, pullInterruptGrace, pullFaultGrace)
	// The link delivers a snapshot every 0.7s, and a part of the transaction that
	// can be stored only every 3.5s: the grace lies between the two.
	pullWatchInterval, pullInterruptGrace, pullFaultGrace = 200*time.Millisecond, 2*time.Second, 4*time.Second
	workerDialer = func(ctx context.Context, addr string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		return slowConn{conn, 8 << 20}, err
	}
	defer func() { workerDialer = nil }()

	logs := &syncLog{}
	c := start(t, Config{
		Target: LocalProcess(), Workers: 1, Concurrency: 1,
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	go checkpointer(c.Bind(t.Context()), 4)

	if !eventually(t, 2*time.Minute, func() bool { return checkpointHome(t, c) }) {
		t.Fatal("the checkpoint never reached the coordinator")
	}
	for _, bad := range []string{"pull of a worker is wedged", "has made no progress"} {
		if strings.Contains(logs.String(), bad) {
			t.Fatalf("a pull that kept receiving was judged stuck:\n%s", logs)
		}
	}
}

// slowConn reads at no more than perSec bytes a second.
type slowConn struct {
	net.Conn
	perSec int
}

func (s slowConn) Read(p []byte) (int, error) {
	n, err := s.Conn.Read(p[:min(len(p), 64<<10)])
	time.Sleep(time.Duration(n) * time.Second / time.Duration(s.perSec))
	return n, err
}

// An event that could never travel is refused where it is recorded, not left to
// fail somewhere out of the caller's sight.
func TestAnEventTooLargeToCarryIsRefused(t *testing.T) {
	c := start(t, Config{Target: InProcess(), Workers: 1})
	_, err := oversized(c.Bind(t.Context()), 0)
	if err == nil || !strings.Contains(err.Error(), "too large to record") {
		t.Fatalf("recording an event over the limit: %v", err)
	}
}

var oversized = flow.Define(func(ctx flow.Context, _ int) (int, error) {
	rec, err := Record[*snapshot](ctx, "huge")
	if err != nil {
		return 0, err
	}
	return 0, rec.Record(&snapshot{Data: make([]byte, txMaxBytes+1)})
}, flow.WithName("test.oversized"))

// A moved job must be handed its predecessor's checkpoint however large it is,
// or the move never finishes and the job never runs again.
func TestAMovedJobIsGivenABigPredecessorRecording(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 2, Concurrency: 1})
	n, err := checkpointer(c.Bind(t.Context()), 4)
	if err != nil {
		t.Fatalf("checkpointer: %v", err)
	}
	if n != snapshotsPerBeat {
		t.Fatalf("the retry replayed %d of the %d snapshots its predecessor recorded", n, snapshotsPerBeat)
	}
}

// A recording discarded once its job is done must not leave the worker's copy
// counted as output the coordinator has yet to bring home: the pull watch would
// hold that against the worker until it was declared lost.
func TestADiscardedRecordingIsNotWaitedFor(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 1})
	ctx := c.Bind(t.Context())
	rec, err := simulate(ctx, 5)
	if err != nil {
		t.Fatalf("simulate: %v", err)
	}
	if err := rec.Discard(ctx); err != nil {
		t.Fatalf("Discard: %v", err)
	}
	w := firstWorker(t, c)
	if !eventually(t, 20*time.Second, func() bool {
		level, err := c.pulledLevel(t.Context(), w, "")
		return err == nil && level
	}) {
		t.Fatalf("after the discard the coordinator still counts itself behind the worker: %v", c.stuckPull(w))
	}
}
