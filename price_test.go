package wings

import (
	"log/slog"
	"testing"
	"time"
)

// pricedMachine is a Machine that only knows its price.
type pricedMachine struct {
	Machine
	perHour float64
}

func (m pricedMachine) HourlyPrice() float64 { return m.perHour }

func pricedWorker(id string, perHour float64, slots, inflight int) *workerConn {
	return &workerConn{id: id, machine: pricedMachine{perHour: perHour},
		stats: &workerStats{Slots: slots}, inflight: inflight}
}

// THE POINT: a job goes to the worker whose slots cost least, even an emptier
// one; only between equally priced workers does the fuller win.
func TestPlacementFillsTheCheapestSlotsFirst(t *testing.T) {
	c := &Cluster{}
	pricey := pricedWorker("pricey", 0.40, 4, 3) // $0.10 a slot, nearly full
	cheap := pricedWorker("cheap", 0.20, 4, 0)   // $0.05 a slot, empty
	c.workers = []*workerConn{pricey, cheap}
	if got := c.pick(); got != cheap {
		t.Fatalf("picked %s; want the cheaper slots", got.id)
	}

	// The same price per slot on a bigger machine: the fuller still first.
	big := pricedWorker("big", 0.80, 16, 2)
	c.workers = []*workerConn{cheap, big}
	if got := c.pick(); got != big {
		t.Fatalf("picked %s; want the fuller of two equally priced", got.id)
	}

	// Unpriced machines are packed as before.
	a, b := &workerConn{id: "a", stats: &workerStats{Slots: 4}, inflight: 1}, &workerConn{id: "b", stats: &workerStats{Slots: 4}, inflight: 2}
	c.workers = []*workerConn{a, b}
	if got := c.pick(); got != b {
		t.Fatalf("picked %s; want the fuller", got.id)
	}
}

// THE POINT: of the workers packing could empty, the costliest is emptied.
func TestPackingEmptiesTheCostliestWorkerFirst(t *testing.T) {
	defer func(d time.Duration) { packAfter = d }(packAfter)
	packAfter = 0

	c := &Cluster{cfg: Config{Scaling: Scaling{Min: 1, Max: 3}}, pending: map[string]*pendingJob{}, log: slog.New(slog.DiscardHandler)}
	cheap := pricedWorker("cheap", 0.10, 4, 1)
	pricey := pricedWorker("pricey", 0.90, 4, 1)
	spare := pricedWorker("spare", 0.10, 4, 0)
	c.workers = []*workerConn{cheap, pricey, spare}
	for i, w := range []*workerConn{cheap, pricey} {
		id := string(rune('a' + i))
		c.pending[id] = &pendingJob{job: jobEnvelope{ID: id}, worker: w, started: time.Now()}
	}
	c.pack(time.Now())
	c.pack(time.Now())
	if !pricey.vacating || cheap.vacating {
		t.Fatalf("emptying cheap=%v pricey=%v; want the pricey one", cheap.vacating, pricey.vacating)
	}
}
