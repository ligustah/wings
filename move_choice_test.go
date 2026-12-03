package wings

import (
	"context"
	"log/slog"
	"slices"
	"testing"
	"time"
)

// THE POINT: rebalance moves the queued job with the least history first.
func TestRebalanceMovesTheLeastHistoryFirst(t *testing.T) {
	now := time.Now()
	q := []*pendingJob{
		{job: jobEnvelope{ID: "big"}, stateBytes: 1 << 20, since: now.Add(-time.Minute)},
		{job: jobEnvelope{ID: "deep"}, since: now.Add(-time.Minute)},
		{job: jobEnvelope{ID: "head"}, since: now.Add(-2 * time.Minute)},
	}
	slices.SortFunc(q, cheaperToMove)
	var got []string
	for _, p := range q {
		got = append(got, p.job.ID)
	}
	if want := []string{"deep", "head", "big"}; !slices.Equal(got, want) {
		t.Fatalf("order %v; want %v", got, want)
	}
}

// THE POINT: rebalance moves only jobs waiting for a slot. A job sent to a
// worker with a slot free starts there at once; its start can be reported late,
// and moving it then only races the worker.
func TestRebalanceLeavesJobsAWorkerHasSlotsFor(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		slots, want int
	}{
		{slots: 2, want: 0},
		{slots: 1, want: 1},
	} {
		busy := &workerConn{id: "busy", inflight: 2}
		idle := &workerConn{id: "idle"}
		c := &Cluster{cfg: Config{Concurrency: tc.slots}, workers: []*workerConn{busy, idle}, pending: map[string]*pendingJob{}}
		for _, id := range []string{"a", "b"} {
			c.pending[id] = &pendingJob{job: jobEnvelope{ID: id}, worker: busy, since: now.Add(-time.Minute)}
		}
		if got := len(c.rebalanceMovesLocked(now)); got != tc.want {
			t.Errorf("with %d slots and 2 jobs sent, rebalance moves %d, want %d", tc.slots, got, tc.want)
		}
	}
}

// THE POINT: asked to hand back fewer attempts than wait for a slot, a worker
// hands back the ones the coordinator named first, never one holding a slot.
func TestAWorkerHandsBackThePreferredAttempts(t *testing.T) {
	n := &workerNode{log: slog.New(slog.DiscardHandler), slotWaiters: map[*jobSlot]struct{}{}, running: map[string]context.CancelCauseFunc{}}
	cancelled := map[string]bool{}
	for _, id := range []string{"a", "b", "c", "d"} {
		s := &jobSlot{n: n, job: jobEnvelope{ID: id}, held: id == "c"}
		n.slotWaiters[s] = struct{}{}
		n.running[attemptKey(id, 0)] = func(error) { cancelled[id] = true }
	}
	n.shed(2, []string{attemptKey("c", 0), attemptKey("b", 0), attemptKey("a", 0)})
	if !cancelled["b"] || !cancelled["a"] || len(cancelled) != 2 {
		t.Fatalf("handed back %v; want b and a, the preferred ones not holding a slot", cancelled)
	}
}
