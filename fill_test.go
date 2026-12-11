package wings

import (
	"context"
	"math"
	"runtime"
	"runtime/metrics"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

// fillFor gives f a sample every workerStatsInterval for d and returns the size it
// settles on.
func fillFor(f *cpuFiller, now *time.Time, d time.Duration, s fillSample) int {
	slots := f.slots
	for end := now.Add(d); now.Before(end); {
		*now = now.Add(workerStatsInterval)
		slots = f.next(*now, s)
		if slots != s.held {
			return slots
		}
	}
	return slots
}

// THE POINT: a worker whose slots are all held, with threads waiting and its
// CPUs part idle, grows by the CPU one job uses: two jobs keeping 56% of the
// machine busy means four fill it.
func TestFillerGrowsByTheCPUAJobUses(t *testing.T) {
	now := time.Unix(0, 0)
	f := newCPUFiller(2, 8, now)
	if got := fillFor(f, &now, time.Minute, fillSample{load: 0.56, held: 2, waiting: 2, memCap: math.MaxInt}); got != 4 {
		t.Fatalf("grew to %d, want 4", got)
	}
}

func TestFillerDoesNotGrowWithoutWaitingThreads(t *testing.T) {
	now := time.Unix(0, 0)
	f := newCPUFiller(2, 8, now)
	if got := fillFor(f, &now, 5*time.Minute, fillSample{load: 0.5, held: 2, memCap: math.MaxInt}); got != 2 {
		t.Fatalf("grew to %d with nothing waiting", got)
	}
}

// A resize counts only once it has taken effect: until the new slots are all
// held the CPUs say nothing about the new size.
func TestFillerWaitsForTheResizeToTakeEffect(t *testing.T) {
	now := time.Unix(0, 0)
	f := newCPUFiller(2, 8, now)
	fillFor(f, &now, time.Minute, fillSample{load: 0.5, held: 2, waiting: 4, memCap: math.MaxInt})
	if got := fillFor(f, &now, 5*time.Minute, fillSample{load: 0.5, held: 2, waiting: 4, memCap: math.MaxInt}); got != 4 {
		t.Fatalf("resized to %d while the last resize had not taken effect", got)
	}
}

func TestFillerGrowsWithinItsBounds(t *testing.T) {
	for _, tc := range []struct {
		name        string
		max, memCap int
		load        float64
		want        int
	}{
		{"by CPU", 16, math.MaxInt, 0.1, 4},
		{"max", 3, math.MaxInt, 0.1, 3},
		{"memory", 16, 3, 0.1, 3},
		{"memory full", 16, 1, 0.1, 2},
		{"idle CPUs", 16, math.MaxInt, 0, 4},
	} {
		now := time.Unix(0, 0)
		f := newCPUFiller(2, tc.max, now)
		if got := fillFor(f, &now, time.Minute, fillSample{load: tc.load, held: 2, waiting: 9, memCap: tc.memCap}); got != tc.want {
			t.Errorf("%s: grew to %d, want %d", tc.name, got, tc.want)
		}
	}
}

// THE POINT: a worker holds its load at fillLoad: past it by more than a job's
// worth it sheds the jobs it can do without, and near it it stays put.
func TestFillerShedsWhatItsLoadCanSpare(t *testing.T) {
	for _, tc := range []struct {
		name  string
		slots int
		load  float64
		want  int
	}{
		{"a job over", 5, 1.41, 4},
		{"jobs got heavier", 4, 2.2, 2},
		{"on target", 4, 1.125, 4},
		{"noise above", 4, 1.2, 4},
		{"noise below", 4, 1.06, 4},
		{"one big job", 1, 3, 1},
	} {
		now := time.Unix(0, 0)
		f := newCPUFiller(tc.slots, 8, now)
		if got := fillFor(f, &now, time.Minute, fillSample{load: tc.load, held: tc.slots, waiting: 1, memCap: math.MaxInt}); got != tc.want {
			t.Errorf("%s: %d slots at load %v went to %d, want %d", tc.name, tc.slots, tc.load, got, tc.want)
		}
	}
}

// Sizing by the load one job adds settles: the size it grows to is one it keeps.
func TestFillerSettles(t *testing.T) {
	now := time.Unix(0, 0)
	f := newCPUFiller(2, 8, now)
	perJob := 0.28
	slots := 2
	for range 10 {
		slots = fillFor(f, &now, time.Minute, fillSample{load: perJob * float64(slots), held: slots, waiting: 3, memCap: math.MaxInt})
	}
	if slots != 4 {
		t.Fatalf("settled at %d, want 4: the fewest whose load reaches %v", slots, fillLoad)
	}
}

func TestGoLoadCountsReadyGoroutines(t *testing.T) {
	s := make([]metrics.Sample, len(goLoadMetrics))
	for i, name := range goLoadMetrics {
		s[i].Name = name
	}
	stop := make(chan struct{})
	defer close(stop)
	procs := runtime.GOMAXPROCS(0)
	for range 2 * procs {
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
			}
		}()
	}
	waitFor(t, "a load past full", func() bool { return goLoad(s) >= 1.5 })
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
