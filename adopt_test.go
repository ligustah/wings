package wings

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

// slowFirst's first attempt goes quiet past its heartbeat bound, ignores being
// stopped, and finishes; every later attempt waits to be stopped.
var slowFirst = struct{ retryStopped atomic.Int32 }{}

var quietThenDone = flow.Define(func(ctx flow.Context, _ int) (string, error) {
	if err := ctx.Heartbeat(0); err != nil {
		return "", err
	}
	if ctx.Attempt() == 0 {
		time.Sleep(2 * time.Second)
		return "first", nil
	}
	select {
	case <-ctx.Done():
		slowFirst.retryStopped.Add(1)
		return "", ctx.Err()
	case <-time.After(time.Minute):
		return "retry", nil
	}
}, flow.WithName("test.quietThenDone"), flow.WithHeartbeatTimeout(300*time.Millisecond))

// THE POINT: a job moved for going quiet that then finishes anyway settles with
// that answer, and the retry is stopped, rather than the answer being dropped
// and the job waiting on its retry.
func TestAMovedAttemptThatFinishesFirstIsKept(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  Config
		// seen says the retry runs in this process, where its stop is observable.
		seen bool
	}{
		{"inprocess", Config{Workers: 2}, true},
		{"p2p", Config{Workers: 2, P2P: &P2P{ReplicationFactor: 2}, Logger: quietP2PLogger()}, true},
		{"local", Config{Target: LocalProcess(), Workers: 2}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !tc.seen && testing.Short() {
				t.Skip("spawns child processes")
			}
			slowFirst.retryStopped.Store(0)
			c := start(t, tc.cfg)
			began := time.Now()
			got, err := quietThenDone(c.Bind(t.Context()), 0)
			if err != nil {
				t.Fatalf("call: %v", err)
			}
			if got != "first" {
				t.Fatalf("got %q, want the moved attempt's answer", got)
			}
			if took := time.Since(began); took > 20*time.Second {
				t.Fatalf("took %s; the job waited on its retry", took)
			}
			if !tc.seen {
				return
			}
			deadline := time.Now().Add(10 * time.Second)
			for slowFirst.retryStopped.Load() == 0 {
				if time.Now().After(deadline) {
					t.Fatal("the retry was never stopped")
				}
				time.Sleep(50 * time.Millisecond)
			}
		})
	}
}

var reapedThenDone = flow.Define(func(ctx flow.Context, _ int) (string, error) {
	if ctx.Attempt() > 0 {
		return "retry", nil
	}
	// The event opens the thread's transaction and the long interval holds it open
	// past its budget, so the backend reaps it and the heartbeat's commit fails.
	if _, err := ctx.Effect(func() (int, error) { return 1, nil }); err != nil {
		return "", err
	}
	time.Sleep(8 * time.Second)
	_ = ctx.Heartbeat(0)
	time.Sleep(30 * time.Second)
	return "first", nil
}, flow.WithName("test.reapedThenDone"), flow.WithHeartbeatTimeout(time.Minute))

// THE POINT: an attempt that can no longer commit is moved as soon as it finds
// out, even when its work ignores the error and runs on, instead of going quiet
// until its heartbeat bound; and its late answer is not taken, since what it
// wrote was lost.
func TestAnAttemptThatCannotCommitIsMovedAtOnce(t *testing.T) {
	defer func(b time.Duration) { attemptTxBudget = b }(attemptTxBudget)
	attemptTxBudget = 500 * time.Millisecond

	c := start(t, Config{Target: InProcess(), Workers: 2, CommitInterval: time.Hour})
	began := time.Now()
	got, err := reapedThenDone(c.Bind(t.Context()), 0)
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	if got != "retry" {
		t.Fatalf("got %q, want the retry's answer", got)
	}
	if took := time.Since(began); took > 30*time.Second {
		t.Fatalf("took %s; the job waited instead of moving", took)
	}
}
