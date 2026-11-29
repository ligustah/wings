package wings

import (
	"context"
	"time"
)

// workerStateStream holds what the coordinator decided about each worker, by
// worker id, while the worker is in the fleet.
const workerStateStream = statePrefix + "workers"

// workerRecord is the coordinator's view of one worker that the worker itself
// does not hold.
type workerRecord struct {
	ID string `json:"id"`
	// Emptying says the worker was being emptied, by packing or to retire it, so
	// it is given no new work and goes once it is idle.
	Emptying bool `json:"emptying,omitempty"`
	// Boot is how long the worker took to come up.
	Boot time.Duration `json:"boot,omitempty"`
	Gone bool          `json:"gone,omitempty"`
}

func (r workerRecord) stateKey() string { return r.ID }
func (r workerRecord) removed() bool    { return r.Gone }

func goneWorker(id string) workerRecord { return workerRecord{ID: id, Gone: true} }

// noteWorkerLocked records what the coordinator has decided about w. Call with
// mu held, so a worker's records are queued in the order its state changed.
func (c *Cluster) noteWorkerLocked(w *workerConn) {
	c.workerStates.put(workerRecord{ID: w.id, Emptying: w.vacating || w.draining, Boot: w.boot})
}

// restoreWorkers gives the workers a predecessor left running what it decided
// about them, and forgets the ones it no longer has. Call before any is adopted.
func (c *Cluster) restoreWorkers(ctx context.Context, workers []*workerConn) error {
	recs, err := c.workerStates.latest(ctx)
	if err != nil {
		return err
	}
	byID := make(map[string]*workerConn, len(workers))
	for _, w := range workers {
		byID[w.id] = w
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range recs {
		w := byID[r.ID]
		if w == nil {
			c.workerStates.remove(r.ID)
			continue
		}
		w.vacating, w.boot = r.Emptying, r.Boot
		c.bootTime = max(c.bootTime, r.Boot)
	}
	return nil
}
