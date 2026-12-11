package wings

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

// fillFor gives f a sample every workerStatsInterval for d, every slot held and
// the CPUs as busy as busy says for that many, and returns the sizes it took.
func fillFor(f *cpuFiller, now *time.Time, d time.Duration, memCap int, busy func(slots int) float64) []int {
	sizes := []int{f.slots}
	for end := now.Add(d); now.Before(end); {
		*now = now.Add(workerStatsInterval)
		if got := f.next(*now, busy(f.slots), f.slots, memCap); got != sizes[len(sizes)-1] {
			sizes = append(sizes, got)
		}
	}
	return sizes
}

// THE POINT: with every slot held, a worker adds slots while its CPUs are not
// full and stops where they are. The cores are what 1 to 8 jobs that fan out used
// on 8-CPU machines.
func TestFillerGrowsUntilTheCPUsAreFull(t *testing.T) {
	cores := []float64{0, 2, 4, 4.9, 5.9, 6.7, 7.4, 7.6, 7.86}
	now := time.Unix(0, 0)
	f := newCPUFiller(4, 16, now)
	got := fillFor(f, &now, 5*time.Minute, math.MaxInt, func(slots int) float64 { return cores[min(slots, 8)] / 8 })
	if want := []int{4, 5, 6, 7, 8, 7, 8}; !slices.Equal(got, want) {
		t.Fatalf("sizes %v, want %v", got, want)
	}
}

// Jobs that got heavier leave slots to spare: the worker sheds them one by one
// until the CPUs are no longer full, takes the last one back, and stays there for
// fillHold.
func TestFillerShedsWhatTheCPUsCanSpare(t *testing.T) {
	now := time.Unix(0, 0)
	f := newCPUFiller(8, 16, now)
	heavy := func(slots int) float64 { return min(1, float64(slots)/4) }
	if got, want := fillFor(f, &now, fillHold, math.MaxInt, heavy), []int{8, 7, 6, 5, 4, 3, 4}; !slices.Equal(got, want) {
		t.Fatalf("sizes %v, want %v", got, want)
	}
	if got, want := fillFor(f, &now, 3*time.Minute, math.MaxInt, heavy), []int{4, 3, 4}; !slices.Equal(got, want) {
		t.Fatalf("after the hold: sizes %v, want %v", got, want)
	}
}

func TestFillerKeepsOneSlot(t *testing.T) {
	now := time.Unix(0, 0)
	f := newCPUFiller(1, 8, now)
	if got := fillFor(f, &now, time.Minute, math.MaxInt, func(int) float64 { return 1 }); !slices.Equal(got, []int{1}) {
		t.Fatalf("sizes %v, want 1 throughout", got)
	}
}

// Free slots mean there is too little work to tell, or that the last resize has
// not taken effect.
func TestFillerWaitsForEverySlotToBeHeld(t *testing.T) {
	now := time.Unix(0, 0)
	f := newCPUFiller(4, 8, now)
	for _, held := range []int{3, 5} {
		for range 60 {
			now = now.Add(workerStatsInterval)
			if got := f.next(now, 0.5, held, math.MaxInt); got != 4 {
				t.Fatalf("resized to %d with %d of 4 slots held", got, held)
			}
		}
	}
}

func TestFillerGrowsWithinItsBounds(t *testing.T) {
	idle := func(int) float64 { return 0.1 }
	for _, tc := range []struct {
		name              string
		max, memCap, want int
	}{
		{"max", 3, math.MaxInt, 3},
		{"memory", 16, 4, 4},
		{"memory full", 16, 1, 2},
	} {
		now := time.Unix(0, 0)
		f := newCPUFiller(2, tc.max, now)
		if fillFor(f, &now, 5*time.Minute, tc.memCap, idle); f.slots != tc.want {
			t.Errorf("%s: grew to %d, want %d", tc.name, f.slots, tc.want)
		}
	}
}

// A slot shed by mistake comes back even where memory holds no more: otherwise
// each try at one fewer would cost a slot for good.
func TestFillerTakesAShedSlotBackWithMemoryFull(t *testing.T) {
	now := time.Unix(0, 0)
	f := newCPUFiller(4, 8, now)
	got := fillFor(f, &now, time.Minute, 1, func(slots int) float64 { return min(1, float64(slots)/4) })
	if want := []int{4, 3, 4}; !slices.Equal(got, want) {
		t.Fatalf("sizes %v, want %v", got, want)
	}
}

func TestFillMemCapLeavesAReserve(t *testing.T) {
	if got := fillMemCap(0, 1<<30); got != math.MaxInt {
		t.Errorf("cap %d with nothing held, want none", got)
	}
	total, avail := machineMemoryGB()*(1<<30), float64(availableMemory())
	if total == 0 {
		t.Skip("machine memory unknown")
	}
	perJob := 1 << 30
	want := int((1 - fillReserve) * total / float64(perJob))
	if avail > 0 {
		want = 2 + int(math.Max(0, avail-fillReserve*total)/float64(perJob))
	}
	if got := fillMemCap(2, uint64(2*perJob)); got != want {
		t.Errorf("cap %d, want %d", got, want)
	}
}

func TestCPUMeterReadsAShare(t *testing.T) {
	m := newCPUMeter()
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
	}
	share, ok := m.read()
	if !ok {
		t.Skip("CPU time not readable here")
	}
	if share <= 0 || share > 1 {
		t.Fatalf("busy share %v, want in (0, 1] after spinning", share)
	}
}

// THE POINT: a grown pool hands its new slots to waiting threads at once, and a
// shrunk one stops no running thread but hands out no freed slot until the held
// ones fit the new size.
func TestSlotsResize(t *testing.T) {
	ctx := context.Background()
	s := newSlots(1)
	if err := s.acquire(ctx, false, 1); err != nil {
		t.Fatal(err)
	}
	got := make(chan struct{})
	go func() {
		if s.acquire(ctx, false, 1) == nil {
			close(got)
		}
	}()
	waitFor(t, "a waiter", func() bool { return s.usage(time.Now()).queued == 1 })
	s.resize(2)
	<-got
	if u := s.usage(time.Now()); u.total != 2 || u.held != 2 {
		t.Fatalf("after growing: %+v", u)
	}

	s.resize(1)
	late := make(chan struct{})
	go func() {
		if s.acquire(ctx, false, 1) == nil {
			close(late)
		}
	}()
	waitFor(t, "a waiter", func() bool { return s.usage(time.Now()).queued == 1 })
	s.release(1)
	select {
	case <-late:
		t.Fatal("a freed slot was handed out while more were held than the pool has")
	case <-time.After(50 * time.Millisecond):
	}
	s.release(1)
	<-late
	if u := s.usage(time.Now()); u.total != 1 || u.held != 1 {
		t.Fatalf("after shrinking: %+v", u)
	}
}

func TestFillCPUReachesTheWorker(t *testing.T) {
	env := map[string]string{}
	Config{CoresPerJob: 2, FillCPU: true}.setSlotsEnv(env)
	if env[envFillCPU] != "1" {
		t.Errorf("remote env %v, want %s set", env, envFillCPU)
	}
	env = map[string]string{}
	Config{Concurrency: 3, FillCPU: true}.setSlotsEnv(env)
	if _, ok := env[envFillCPU]; ok {
		t.Errorf("a fixed concurrency was told to fill its CPUs: %v", env)
	}
	c := &Cluster{cfg: Config{FillCPU: true}}
	if got := c.withSchedEnv(nil); len(got) != 1 || got[0] != envFillCPU+"=1" {
		t.Errorf("local env %v", got)
	}
}

func TestFillMaxFromEnv(t *testing.T) {
	cpus := thisMachine().CPUs
	t.Setenv(envMemPerJob, "")
	if got := fillMaxFromEnv(1); got != 2*cpus {
		t.Errorf("max %d, want two per CPU, %d", got, 2*cpus)
	}
	if got := fillMaxFromEnv(2*cpus + 3); got != 2*cpus+3 {
		t.Errorf("max %d, want the %d it was sized to", got, 2*cpus+3)
	}
	if machineMemoryGB() > 0 {
		t.Setenv(envMemPerJob, "1e6")
		if got := fillMaxFromEnv(4); got != 1 {
			t.Errorf("max %d, want the one job memory holds", got)
		}
	}
}

var spin = flow.Define(func(ctx flow.Context, d time.Duration) (int, error) {
	n := 0
	for end := time.Now().Add(d); time.Now().Before(end); n++ {
	}
	return n, nil
}, flow.WithName("test.spin"))

// THE POINT: a worker process told to fill its CPUs grows past the one job it
// was sized for while work waits and its machine has room, and the coordinator
// learns its new size.
func TestAWorkerFillsItsCPUs(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns a child process and watches it for a minute")
	}
	cpus := thisMachine().CPUs
	if cpus < 4 {
		t.Skip("too few CPUs to see one job leave room")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 1, CPUsPerJob: float64(cpus), FillCPU: true})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- c.Run(ctx, flow.NewName(), func(ctx flow.Context) error {
			var spins []*flow.Future[int]
			for range 4 * cpus {
				spins = append(spins, ctx.Go(spin, time.Second))
			}
			for _, s := range spins {
				if _, err := s.Await(ctx); err != nil {
					return err
				}
			}
			return nil
		})
	}()

	slots := func() int {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, w := range c.workers {
			if w.stats != nil {
				return w.stats.Slots
			}
		}
		return 0
	}
	deadline := time.Now().Add(3 * time.Minute)
	for slots() < 2 {
		select {
		case err := <-done:
			t.Fatalf("the run ended (%v) with the worker at %d slots", err, slots())
		case <-time.After(time.Second):
		}
		if time.Now().After(deadline) {
			t.Fatalf("the worker stayed at %d slots", slots())
		}
	}
}
