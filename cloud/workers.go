package cloud

import (
	"fmt"
	"log/slog"
	"slices"
	"strings"
)

// WithWorkers drops the offers whose platform runs no worker in embedded
// ([wings.EmbeddedWorkers]), warning once per machine type, and fails if none
// is left. With none embedded, a worker can be compiled for any.
func WithWorkers(offers []Offer, embedded []string, log *slog.Logger) ([]Offer, error) {
	if len(embedded) == 0 {
		return offers, nil
	}
	var out []Offer
	skipped := map[string]bool{}
	for _, o := range offers {
		if slices.Contains(embedded, o.Platform()) {
			out = append(out, o)
			continue
		}
		if !skipped[o.Type()] {
			skipped[o.Type()] = true
			log.Warn("wings: machine type skipped: this binary carries no worker for its CPU",
				"machine_type", o.Type(), "needs", o.Platform(), "embedded", embedded)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no machine type runs a worker this binary carries (%s); "+
			"rebuild with wings build -worker naming their platforms", strings.Join(embedded, ", "))
	}
	return out, nil
}

// SplitList splits a comma-separated flag value, dropping empty parts.
func SplitList(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
