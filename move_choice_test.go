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
