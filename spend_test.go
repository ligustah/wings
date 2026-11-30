package wings

import (
	"math"
	"testing"
	"time"
)

type leasedPricedMachine struct {
	pricedMachine
	lease string
}

func (m leasedPricedMachine) ID() string { return m.lease }

// THE POINT: what has been spent is each priced machine's price over the time it
// was held: a released machine's clock stops, a held one's keeps running, and a
// machine that knows no price, or is released twice, adds nothing more.
func TestSpendIsEachMachinesPriceOverTheTimeHeld(t *testing.T) {
	t0 := time.Now()
	at := func(d time.Duration) time.Time { return t0.Add(d) }
	var l spendLedger

	l.acquired(leasedPricedMachine{pricedMachine{perHour: 0.10}, "a"}, at(0))
	l.acquired(leasedPricedMachine{pricedMachine{perHour: 0.30}, "b"}, at(30*time.Minute))
	l.acquired(stubMachine{id: "unpriced"}, at(0))
	l.acquired(leasedPricedMachine{pricedMachine{perHour: 9}, "a"}, at(time.Hour)) // already held

	if got := l.total(at(time.Hour)); !nearly(got, 0.10+0.15) {
		t.Fatalf("after an hour spent %.4f, want 0.25", got)
	}
	l.releasedLease("a", at(2*time.Hour))
	l.releasedLease("a", at(5*time.Hour))
	l.releasedLease("unpriced", at(5*time.Hour))
	if got := l.total(at(3 * time.Hour)); !nearly(got, 0.20+0.75) {
		t.Fatalf("after three hours spent %.4f, want 0.95: a stopped at two hours, b still running", got)
	}
}

func nearly(a, b float64) bool { return math.Abs(a-b) < 1e-9 }
