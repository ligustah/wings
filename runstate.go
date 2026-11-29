package wings

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/ligustah/wings/flow"
)

// runStateStream holds every run not yet over, by run name.
const runStateStream = statePrefix + "runs"

// runRecord is one run a coordinator began and has not seen end. Workflow is
// the root it runs, or empty for a body given in code ([Cluster.Run]), which only
// that code can resume.
type runRecord struct {
	Name     string `json:"name"`
	Workflow string `json:"workflow,omitempty"`
	Ended    bool   `json:"ended,omitempty"`
}

func (r runRecord) stateKey() string { return r.Name }
func (r runRecord) removed() bool    { return r.Ended }

func endedRun(name string) runRecord { return runRecord{Name: name, Ended: true} }

// beginRun records run as under way on this coordinator before it starts, and
// returns the call that ends it. A run that ends but for being interrupted —
// the caller gave up or the cluster stopped — is over; an interrupted one stays
// recorded for [Cluster.ResumeRuns].
func (c *Cluster) beginRun(ctx context.Context, name, workflow string) func(err error) {
	c.mu.Lock()
	c.hosted[name]++
	c.mu.Unlock()
	if err := <-c.openRuns.put(runRecord{Name: name, Workflow: workflow}); err != nil {
		c.log.Warn("wings: could not record a run as under way; a coordinator taking over will not resume it",
			"run", name, "err", err)
	}
	return func(err error) {
		c.mu.Lock()
		if c.hosted[name]--; c.hosted[name] <= 0 {
			delete(c.hosted, name)
		}
		c.mu.Unlock()
		if err == nil || ctx.Err() == nil {
			c.openRuns.remove(name)
		}
	}
}

// ResumeRuns carries on every run a previous coordinator over this cluster
// left unfinished, whose root this program declares and this cluster is not
// already running, and returns once they have all ended, joining their
// failures. A run begun with [Cluster.Run] is left to the code that began it.
func (c *Cluster) ResumeRuns(ctx context.Context) error {
	_, err := c.resumeRuns(ctx, "")
	return err
}

// resumeRuns is ResumeRuns, leaving out the run named except, and reports how
// many runs it resumed.
func (c *Cluster) resumeRuns(ctx context.Context, except string) (int, error) {
	runs, err := c.openRuns.latest(ctx)
	if err != nil {
		return 0, err
	}
	declared := flow.Workflows()
	var (
		mu      sync.Mutex
		errs    []error
		wg      sync.WaitGroup
		resumed int
	)
	for _, r := range runs {
		c.mu.Lock()
		running := c.hosted[r.Name] > 0
		c.mu.Unlock()
		if running || r.Name == except {
			continue
		}
		if r.Workflow == "" || !slices.ContainsFunc(declared, func(w flow.WorkflowInfo) bool { return w.Name == r.Workflow }) {
			c.log.Warn("wings: a run is unfinished, but this program does not declare its root; leaving it",
				"run", r.Name, "root", r.Workflow)
			continue
		}
		resumed++
		c.log.Info("wings: resuming a run a previous coordinator left unfinished", "run", r.Name)
		wg.Go(func() {
			if err := c.runWorkflow(ctx, r.Workflow, nil); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("wings: run %s: %w", r.Name, err))
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return resumed, errors.Join(errs...)
}
