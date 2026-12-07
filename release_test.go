package wings

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// hangingCloud supplies one machine, then the rest, the last of which never gets
// its worker started.
type hangingCloud struct{ *shortCloud }

type hangingMachine struct{ Machine }

func (hangingMachine) Start(ctx context.Context, _ string, _ map[string]string) error {
	<-ctx.Done()
	return ctx.Err()
}

func (c hangingCloud) Provision(ctx context.Context, leases []string) ([]Machine, error) {
	ms, err := c.shortCloud.Provision(ctx, leases)
	if n := len(ms); n > 1 {
		ms[n-1] = hangingMachine{ms[n-1]}
	}
	return ms, err
}

// THE POINT: a Stop that lands during a scale-up deletes the machines it has
// already brought up too. Seen for real: ctrl+c while one of 11 new workers was
// still coming up left the other 10 running.
func TestStopDeletesTheMachinesOfAScaleUpUnderWay(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	cloud := hangingCloud{&shortCloud{fakeCloud: newFakeCloud(t), supply: func(call int) int {
		if call == 0 {
			return 1
		}
		return 99
	}}}
	c, err := Start(t.Context(), Config{Target: Remote(cloud), Workers: 4, Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	ready := func() int {
		n := 0
		for _, lease := range cloud.leases() {
			if w, err := c.machines.workerFor(t.Context(), lease); err == nil && w != "" {
				n++
			}
		}
		return n
	}
	if !eventually(t, 60*time.Second, func() bool { return ready() == 3 }) {
		t.Fatalf("%d machines have a worker, want the first and 2 of the scale-up's 3", ready())
	}
	if n := c.Workers(); n != 1 {
		t.Fatalf("%d workers in service, want the scale-up still under way", n)
	}

	if err := c.Stop(context.Background()); err != nil {
		t.Errorf("Stop: %v", err)
	}
	if n := cloud.existing(); n != 0 {
		t.Fatalf("%d machines left running after Stop", n)
	}
}

// releasingCloud is a fakeCloud that can delete by lease, unless refusing.
type releasingCloud struct {
	reattachingCloud
	refusing atomic.Bool
	// unreachable makes Reattach find nothing.
	unreachable bool
}

func newReleasingCloud(t *testing.T) *releasingCloud {
	return &releasingCloud{reattachingCloud: reattachingCloud{newFakeCloud(t)}}
}

func (c *releasingCloud) Reattach(ctx context.Context, leases []string) ([]Machine, error) {
	if c.unreachable {
		return nil, nil
	}
	return c.reattachingCloud.Reattach(ctx, leases)
}

func (c *releasingCloud) Release(ctx context.Context, leases []string) error {
	if c.refusing.Load() {
		return errors.New("fake cloud: not answering")
	}
	c.mu.Lock()
	var ms []*fakeMachine
	for lease, m := range c.live {
		if slices.Contains(leases, lease) {
			ms = append(ms, m)
		}
	}
	c.mu.Unlock()
	for _, m := range ms {
		_ = m.Close(ctx)
	}
	return nil
}

// THE POINT: a start that fails deletes the machines it asked for, even one the
// provider made but never handed over.
func TestAFailedStartDeletesWhatItAskedFor(t *testing.T) {
	shortenStart(t, 0)
	cloud := newReleasingCloud(t)
	cloud.failProvisionAfter = 1
	if _, err := Start(t.Context(), Config{Target: Remote(cloud), Dir: t.TempDir(), Workers: 2}); err == nil {
		t.Fatal("want Start to fail when provisioning does")
	}
	if n := cloud.existing(); n != 0 {
		t.Fatalf("%d machines left running after a failed start", n)
	}
}

// THE POINT: Stop deletes every machine ever asked for and not known gone, and
// one the cloud would not confirm gone stays on record for the next start.
func TestStopDeletesMachinesItDoesNotHold(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	for _, refusing := range []bool{false, true} {
		cloud, dir := newReleasingCloud(t), t.TempDir()
		c, err := Start(t.Context(), Config{Target: Remote(cloud), Dir: dir, Workers: 1})
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		if err := c.machines.write(t.Context(), machineRecord{Kind: machineIntent, Lease: "stray"}); err != nil {
			t.Fatal(err)
		}
		if _, err := cloud.Provision(t.Context(), []string{"stray"}); err != nil {
			t.Fatal(err)
		}
		cloud.refusing.Store(refusing)
		if err := c.Stop(context.Background()); (err != nil) != refusing {
			t.Errorf("refusing %v: Stop: %v", refusing, err)
		}
		if refusing {
			if got := cloud.leases(); !slices.Equal(got, []string{"stray"}) {
				t.Fatalf("left %v, want only the stray", got)
			}
			cloud.refusing.Store(false)
			c, err := Start(t.Context(), Config{Target: Remote(cloud), Dir: dir, Workers: 1})
			if err != nil {
				t.Fatalf("second Start: %v", err)
			}
			if slices.Contains(cloud.leases(), "stray") {
				t.Error("the next start left the stray running")
			}
			if err := c.Stop(context.Background()); err != nil {
				t.Errorf("second Stop: %v", err)
			}
		}
		if n := cloud.existing(); n != 0 {
			t.Errorf("refusing %v: %d machines left running", refusing, n)
		}
	}
}

// THE POINT: a machine a previous coordinator left that cannot be reached again
// is deleted, not written off as gone.
func TestAMachineThatCannotBeReachedAgainIsDeleted(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	cloud, dir := newReleasingCloud(t), t.TempDir()
	cfg := Config{Target: Remote(cloud), Dir: dir, Workers: 1}
	first, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	left := cloud.leases()
	abandon(t, first)

	cloud.unreachable = true
	second, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatalf("second Start: %v", err)
	}
	defer func() { _ = second.Stop(context.Background()) }()
	if got := cloud.leases(); len(got) != 1 || got[0] == left[0] {
		t.Fatalf("running %v, want only a new machine in place of %v", got, left)
	}
}
