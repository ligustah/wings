package wings

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// shortCloud is a fakeCloud that, on its nth Provision call, supplies only
// supply(n) of the machines asked for.
type shortCloud struct {
	*fakeCloud
	supply func(call int) int

	mu    sync.Mutex
	calls int
}

func (c *shortCloud) Provision(ctx context.Context, leases []string) ([]Machine, error) {
	c.mu.Lock()
	n := min(c.supply(c.calls), len(leases))
	c.calls++
	c.mu.Unlock()
	machines, err := c.fakeCloud.Provision(ctx, leases[:n])
	if err == nil && n < len(leases) {
		err = errors.New("fake cloud: out of capacity")
	}
	return machines, err
}

func shortenStart(t *testing.T, grace time.Duration) {
	t.Helper()
	g, r := startGrace, startRetry
	t.Cleanup(func() { startGrace, startRetry = g, r })
	startGrace, startRetry = grace, 100*time.Millisecond
}

// THE POINT: a start that gets only some of its machines runs on those and
// brings the rest up in the background, rather than failing the run.
func TestAStartShortOfMachinesRunsOnWhatCameUp(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	cloud := &shortCloud{fakeCloud: newFakeCloud(t), supply: func(call int) int {
		if call == 0 {
			return 1
		}
		return 99
	}}
	c, err := Start(t.Context(), Config{Target: Remote(cloud), Workers: 2, Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = c.Stop(context.Background()) })
	if n := c.Workers(); n != 1 {
		t.Fatalf("started with %d workers, want the 1 that came up", n)
	}
	deadline := time.Now().Add(60 * time.Second)
	for c.Workers() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("the missing worker was never brought up; %d live", c.Workers())
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// THE POINT: a start that gets no machine at all keeps trying for the grace
// period, and starts as soon as one comes up.
func TestAStartWithNoMachineYetKeepsTrying(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	shortenStart(t, time.Minute)
	cloud := &shortCloud{fakeCloud: newFakeCloud(t), supply: func(call int) int {
		if call < 2 {
			return 0
		}
		return 99
	}}
	c, err := Start(t.Context(), Config{Target: Remote(cloud), Workers: 1, Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = c.Stop(context.Background()) })
	if n := c.Workers(); n != 1 {
		t.Fatalf("started with %d workers, want 1", n)
	}
}

// THE POINT: a start that gets no machine for the whole grace period fails, and
// says why.
func TestAStartThatNeverGetsAMachineFails(t *testing.T) {
	shortenStart(t, time.Second)
	cloud := &shortCloud{fakeCloud: newFakeCloud(t), supply: func(int) int { return 0 }}
	_, err := Start(t.Context(), Config{Target: Remote(cloud), Workers: 1, Dir: t.TempDir()})
	if err == nil {
		t.Fatal("Start succeeded with no machine")
	}
	if cloud.calls < 2 {
		t.Fatalf("Start gave up after %d tries, want it to retry within the grace", cloud.calls)
	}
}
