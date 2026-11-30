package wings

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

// THE POINT: asking a worker again for the same jobs it has not handed back yet
// is logged once, not every cooldown, while a new ask after the excess clears
// is logged again.
func TestARepeatedShedAskIsLoggedOnce(t *testing.T) {
	full := &workerConn{id: "full", inflight: 3}
	spare := &workerConn{id: "spare"}
	now := time.Now()
	logs := &syncLog{}
	c := &Cluster{
		cfg:     Config{Concurrency: 1},
		log:     slog.New(slog.NewTextHandler(logs, nil)),
		workers: []*workerConn{full, spare},
		pending: map[string]*pendingJob{
			"a": {job: jobEnvelope{ID: "a"}, worker: full, placed: true, started: now},
			"b": {job: jobEnvelope{ID: "b"}, worker: full, placed: true, started: now},
			"c": {job: jobEnvelope{ID: "c"}, worker: full, placed: true, started: now},
		},
	}
	asked := func() int { return strings.Count(logs.String(), "hand back jobs it has no slot for") }

	for i := range 5 {
		c.shedOverfull(now.Add(time.Duration(i) * 2 * shedCooldown))
	}
	if got := asked(); got != 1 {
		t.Fatalf("logged the same ask %d times, want once", got)
	}

	full.inflight = 1
	c.shedOverfull(now.Add(20 * shedCooldown))
	full.inflight = 3
	c.shedOverfull(now.Add(22 * shedCooldown))
	if got := asked(); got != 2 {
		t.Fatalf("logged %d asks, want a second once the excess came back", got)
	}
}
