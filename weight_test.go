package wings

import (
	"context"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

var heavyJob = flow.Define(func(flow.Context, int) (int, error) { return 0, nil },
	flow.WithName("wings.test.heavy"), flow.WithResources(flow.Resources{MemoryGB: 6}))

// THE POINT: a job takes one slot unless its activity declares more of a
// resource than a slot's share of the machine, then as many as it needs, and
// never more than the machine has.
func TestAJobWeighsTheSlotsItsResourcesTake(t *testing.T) {
	_ = heavyJob
	m := MachineSize{CPUs: 8, Cores: 8, MemoryGB: 16} // 8 slots of 2 GiB
	for _, tc := range []struct {
		fn    string
		slots int
		m     MachineSize
		want  int
	}{
		{"wings.test.heavy", 8, m, 3},
		{"wings.test.heavy", 2, m, 1},
		{"wings.test.heavy", 8, MachineSize{CPUs: 8, MemoryGB: 4}, 8},
		{"wings.test.heavy", 8, MachineSize{CPUs: 8}, 1},
		{"undeclared", 8, m, 1},
	} {
		if got := jobWeight(tc.fn, tc.slots, tc.m); got != tc.want {
			t.Errorf("%s on %d slots of %+v: %d, want %d", tc.fn, tc.slots, tc.m, got, tc.want)
		}
	}
}

// THE POINT: a worker's slots are taken by weight: a big job waits until its
// share is free, and small jobs queued behind it do not pass it.
func TestABigJobIsNotPassedBySmallOnes(t *testing.T) {
	s := newSlots(4)
	ctx := context.Background()
	if err := s.acquire(ctx, false, 3); err != nil {
		t.Fatal(err)
	}
	ran := make(chan string, 2)
	take := func(who string, n int) {
		if err := s.acquire(ctx, false, n); err != nil {
			t.Error(err)
			return
		}
		ran <- who
	}
	go take("big", 3)
	time.Sleep(20 * time.Millisecond)
	go take("small", 1)
	time.Sleep(20 * time.Millisecond)
	select {
	case who := <-ran:
		t.Fatalf("%s ran with one slot free and the big job first in line", who)
	default:
	}
	s.release(3)
	got := map[string]bool{<-ran: true, <-ran: true}
	if !got["big"] || !got["small"] {
		t.Fatalf("ran %v once the slots were free, want both", got)
	}
}

// THE POINT: the coordinator counts a worker's load in slots, so a heavy job
// fills as many as it takes there, and gives them all back.
func TestTheCoordinatorChargesAJobItsWeight(t *testing.T) {
	c := &Cluster{cfg: Config{}}
	w := &workerConn{id: "w", stats: &workerStats{Slots: 8, CPUs: 8, Cores: 8, MemoryGB: 16}}
	p := &pendingJob{job: jobEnvelope{Func: "wings.test.heavy"}, worker: w}
	c.charge(w, p)
	if w.load() != 3 || !c.hasRoom(w) {
		t.Fatalf("load %d after a 6 GiB job on 8 slots of 2 GiB, want 3 and room", w.load())
	}
	p.blocked, w.blocked = true, p.weight
	c.unblockLocked(p)
	if w.blocked != 0 {
		t.Errorf("blocked %d after the job woke, want 0", w.blocked)
	}
	c.release(w, p)
	if w.inflight != 0 {
		t.Errorf("inflight %d after release, want 0", w.inflight)
	}
}

// THE POINT: the autoscaler counts the backlog in slots, so heavy jobs call for
// as many machines as they fill.
func TestTheBacklogIsCountedInSlots(t *testing.T) {
	w := &workerConn{id: "w", stats: &workerStats{Slots: 8, CPUs: 8, Cores: 8, MemoryGB: 16}}
	c := &Cluster{workers: []*workerConn{w}}
	ps := []*pendingJob{{job: jobEnvelope{Func: "wings.test.heavy"}}, {job: jobEnvelope{Func: "wings.test.heavy"}}, {job: jobEnvelope{Func: "light"}}}
	if got := c.slotsTakenLocked(ps); got != 3+3+1 {
		t.Errorf("two 6 GiB jobs and a light one take %d slots of 2 GiB, want 7", got)
	}
	if got := (&Cluster{}).slotsTakenLocked(ps); got != 3 {
		t.Errorf("with no worker to weigh them on, %d, want one each", got)
	}
}
