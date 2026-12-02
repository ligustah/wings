package wings

import (
	"crypto/rand"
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

// A heartbeat's checkpoint must reach the coordinator however large it is. The
// coordinator pulls a worker's transactions one message each, so one larger than
// a message never arrived: the pull failed on it forever, nothing after it came
// home either, and the worker was eventually declared lost.
func TestABigCheckpointComesHome(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 1, Concurrency: 1})
	ctx := c.Bind(t.Context())
	go checkpointer(ctx, 4)

	waitFor(t, "the checkpoint to reach the coordinator", func() bool {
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
	})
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

// A moved job must be handed its predecessor's checkpoint however large it is.
// The copy onto the new worker moved a fixed number of records per message, so
// one of big snapshots never fit, and the copy retried it forever: the job was
// never started again.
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
