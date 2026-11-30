package wings

import (
	"sync"
	"time"
)

// spendLedger adds up what the machines this coordinator has held cost: each
// [Priced] machine's hourly price over the time from when it was provisioned or
// reattached until it was released.
type spendLedger struct {
	mu       sync.Mutex
	released float64 // US dollars, machines already gone
	up       map[string]heldMachine
}

type heldMachine struct {
	m     Priced
	since time.Time
}

func (l *spendLedger) acquired(m Machine, at time.Time) {
	p, ok := m.(Priced)
	if !ok {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.up == nil {
		l.up = map[string]heldMachine{}
	}
	if _, held := l.up[m.ID()]; !held {
		l.up[m.ID()] = heldMachine{m: p, since: at}
	}
}

// releasedLease stops the clock on a machine; a lease not held is ignored.
func (l *spendLedger) releasedLease(lease string, at time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	h, ok := l.up[lease]
	if !ok {
		return
	}
	delete(l.up, lease)
	l.released += h.cost(at)
}

// total is what every machine held so far has cost by now, in US dollars.
func (l *spendLedger) total(now time.Time) float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	sum := l.released
	for _, h := range l.up {
		sum += h.cost(now)
	}
	return sum
}

func (h heldMachine) cost(at time.Time) float64 {
	return h.m.HourlyPrice() * max(0, at.Sub(h.since).Hours())
}
