package wings

import (
	"math"
	"testing"
	"time"
)

func (t trend) near(o trend) bool {
	for i := range t {
		if math.Abs(t[i]-o[i]) > 1e-9*max(1, math.Abs(o[i])) {
			return false
		}
	}
	return true
}

// THE POINT: a trend reads like a load average. A steady rate reads the same in
// every window however briefly it was seen, and once it stops the last minute
// falls first while fifteen minutes still remembers it.
func TestATrendAveragesEachWindow(t *testing.T) {
	var tr trend
	var seen time.Duration
	feed := func(rate float64, d time.Duration) {
		for step := 2 * time.Second; d > 0; d -= step {
			tr.add(rate, step)
			seen += step
		}
	}

	feed(10, 10*time.Second)
	if got := tr.over(seen); !got.near(trend{10, 10, 10}) {
		t.Fatalf("10/s for 10s reads %v; want 10 in every window", got)
	}

	feed(10, 20*time.Minute)
	feed(0, 2*time.Minute)
	got := tr.over(seen)
	if got[0] > 2 || !(got[0] < got[1] && got[1] < got[2]) || got[2] < 8 {
		t.Fatalf("2m idle after 20m at 10/s reads %v; want 1m near 0, rising through 5m to 15m near 10", got)
	}
}
