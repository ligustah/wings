package wings

import (
	"math"
	"time"
)

// trend is a rate averaged over each of trendWindows the way a load average
// is: the newest samples weigh most, and nothing is kept per sample.
type trend [3]float64

// trendWindows are the windows a trend averages over, in the order it holds them.
var trendWindows = [3]time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute}

// add folds in a rate that held for dt.
func (t *trend) add(rate float64, dt time.Duration) {
	for i, w := range trendWindows {
		keep := math.Exp(-dt.Seconds() / w.Seconds())
		t[i] = t[i]*keep + rate*(1-keep)
	}
}

// plus is the trend of two rates taken together.
func (t trend) plus(o trend) trend {
	for i := range t {
		t[i] += o[i]
	}
	return t
}

// over is t as averages, for a trend fed for seen. A window longer than that
// averages what was seen instead of counting the time before as idle.
func (t trend) over(seen time.Duration) trend {
	var out trend
	for i, w := range trendWindows {
		if c := -math.Expm1(-seen.Seconds() / w.Seconds()); c > 0 {
			out[i] = t[i] / c
		}
	}
	return out
}
