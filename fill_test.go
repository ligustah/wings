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
		b := busy(f.slots)
		if got := f.next(*now, min(b, 1), b, f.slots, memCap); got != sizes[len(sizes)-1] {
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
	if want := []int{4, 5, 6, 7, 8}; !slices.Equal(got, want) {
		t.Fatalf("sizes %v, want %v", got, want)
	}
}

// THE POINT: a worker offers a slot up only when its load is past fillOver, the
// rest would still fill its CPUs, and the load average has caught up with its
// size. High load with idle CPUs is bursts, and calls for more jobs.
func TestFillerOffersASlotItCanSpare(t *testing.T) {
	for _, tc := range []struct {
		name       string
		slots      int
		busy, load float64
		d          time.Duration
		want       bool
	}{
		{"overloaded", 8, 1, 1.25, 2 * time.Minute, true},
		{"load average behind", 8, 1, 1.25, 45 * time.Second, false},
		{"in the band", 8, 1, 1.15, 2 * time.Minute, false},
		{"one fewer leaves idle CPUs", 2, 1, 1.5, 2 * time.Minute, false},
		{"one big job", 1, 1, 3, 2 * time.Minute, false},
		{"load unknown", 8, 1, 0, 2 * time.Minute, false},
		{"bursts over idle CPUs", 8, 0.9, 1.5, 2 * time.Minute, false},
	} {
		now := time.Unix(0, 0)
		f := newCPUFiller(tc.slots, tc.slots, now)
		for end := now.Add(tc.d); now.Before(end); {
			now = now.Add(workerStatsInterval)
			f.next(now, tc.busy, tc.load, tc.slots, math.MaxInt)
		}
		if f.spare != tc.want || f.slots != tc.slots {
			t.Errorf("%s: spare %v at %d slots, want %v at %d", tc.name, f.spare, f.slots, tc.want, tc.slots)
		}
	}
}

// A slot given up that leaves the CPUs short comes back, even where memory holds
// no more, and the worker offers none for fillHold.
func TestFillerTakesBackASlotItNeeded(t *testing.T) {
	now := time.Unix(0, 0)
	f := newCPUFiller(8, 8, now)
	load := func(slots int) float64 {
		if slots < 8 {
			return 0.9
		}
		return 1.25
	}
	fillFor(f, &now, 2*time.Minute, 1, load)
	if !f.spare {
		t.Fatal("offered no slot at load 1.25")
	}
	f.giveUp(now, 1)
	if got, want := fillFor(f, &now, fillHold, 1, load), []int{7, 8}; !slices.Equal(got, want) || f.spare {
		t.Fatalf("sizes %v, offering %v; want %v and no offer", got, f.spare, want)
	}
	if fillFor(f, &now, time.Minute, 1, load); !f.spare {
		t.Fatalf("offered no slot after %v", fillHold)
	}
}

// What a worker may grow to is its most until it is full at some size, or has not
// grown for a while, and then that size.
func TestFillerSaysWhatItMayGrowTo(t *testing.T) {
	now := time.Unix(0, 0)
	f := newCPUFiller(2, 8, now)
	if got := f.most(now, math.MaxInt); got != 8 {
		t.Errorf("at the start: %d, want the 8 it may reach", got)
	}
	if got := f.most(now, 5); got != 5 {
		t.Errorf("with memory for 5: %d", got)
	}
	if got := f.most(now.Add(fillGrowing), math.MaxInt); got != 2 {
		t.Errorf("not grown for %v: %d, want its 2", fillGrowing, got)
	}
	fillFor(f, &now, fillWindow, math.MaxInt, func(int) float64 { return 0.5 })
	if got := f.most(now, math.MaxInt); f.slots != 3 || got != 8 {
		t.Errorf("after growing to %d: %d, want 8", f.slots, got)
	}
	fillFor(f, &now, fillWindow, math.MaxInt, func(int) float64 { return 1 })
	if got := f.most(now, math.MaxInt); got != 3 {
		t.Errorf("full at 3: %d, want 3", got)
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
			if got := f.next(now, 0.5, 0.5, held, math.MaxInt); got != 4 {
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

func TestParseLoadAverage(t *testing.T) {
	for in, want := range map[string]float64{"15.43 4.88 1.87 26/846 29274\n": 15.43, "": 0, "x": 0} {
		if got := parseLoadAverage(in); got != want {
			t.Errorf("parseLoadAverage(%q) = %v, want %v", in, got, want)
		}
	}
}

// THE POINT: an overloaded worker has a running job moved only while another has
// a slot free, the one cheapest to move, and stops counting its slot at once so
// the job does not come straight back.
func TestAnOverloadedWorkerHandsAJobToOneWithRoom(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name     string
		idle     int
		cpu      float64
		unplaced bool
		redo     time.Duration
		want     string
	}{
		{"room", 1, 4, false, time.Second, "small"},
		{"no room", 0, 4, false, time.Second, ""},
		{"room spoken for", 1, 4, true, time.Second, ""},
		{"room on a worker just as full", 1, 7.9, false, time.Second, ""},
		{"too much to redo", 1, 4, false, time.Hour, ""},
	} {
		busy := &workerConn{id: "busy", inflight: 3, stats: &workerStats{Slots: 3, Spare: true}}
		other := &workerConn{id: "other", inflight: 2 - tc.idle, stats: &workerStats{Slots: 2, CPUs: 8, CPU: tc.cpu}}
		c := &Cluster{workers: []*workerConn{busy, other}, pending: map[string]*pendingJob{}}
		for id, bytes := range map[string]int64{"big": 1 << 20, "small": 1, "mid": 1 << 10} {
			c.pending[id] = &pendingJob{job: jobEnvelope{ID: id}, worker: busy, weight: 1, stateBytes: bytes,
				since: now.Add(-time.Hour), started: now.Add(-time.Hour), checkpointAt: now.Add(-tc.redo)}
		}
		if tc.unplaced {
			c.pending["new"] = &pendingJob{job: jobEnvelope{ID: "new"}}
		}
		got := ""
		for _, m := range c.overloadMovesLocked(now) {
			got += m.job
		}
		if got != tc.want {
			t.Errorf("%s: moved %q, want %q", tc.name, got, tc.want)
		}
		if want := 3 - len(got)/len("small"); busy.stats.Slots != want {
			t.Errorf("%s: worker counted at %d slots, want %d", tc.name, busy.stats.Slots, want)
		}
		if again := c.overloadMovesLocked(now); len(again) > 0 && tc.want != "" {
			t.Errorf("%s: moved another at once", tc.name)
		}
	}
}

// THE POINT: with FillCPU a job goes to a worker with CPU to spare before one
// that is fuller but has none.
func TestAJobIsPlacedWhereThereIsCPU(t *testing.T) {
	full := &workerConn{id: "full", inflight: 3, stats: &workerStats{Slots: 4, CPUs: 8, CPU: 7.9}}
	half := &workerConn{id: "half", inflight: 1, stats: &workerStats{Slots: 4, CPUs: 8, CPU: 4}}
	c := &Cluster{cfg: Config{FillCPU: true}, workers: []*workerConn{full, half}}
	if w := c.pick(); w != half {
		t.Errorf("placed on %s", w.id)
	}
	c.cfg.FillCPU = false
	if w := c.pick(); w != full {
		t.Errorf("without FillCPU placed on %s, want the fuller", w.id)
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

var untilStopped = flow.Define(func(ctx flow.Context, d time.Duration) (int, error) {
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	return 1, nil
}, flow.WithName("test.untilStopped"))

// THE POINT: a running job moved off an overloaded worker runs on the one with a
// slot free, and the worker it left runs with a slot fewer.
func TestAJobMovesOffAnOverloadedWorker(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	cpus := thisMachine().CPUs
	if cpus < 4 {
		t.Skip("too few CPUs for two slots a worker")
	}
	defer func(d time.Duration) { packAfter = d }(packAfter)
	packAfter = 0
	c := start(t, Config{Target: LocalProcess(), Workers: 2, CPUsPerJob: float64(cpus) / 2, FillCPU: true})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go c.Run(ctx, flow.NewName(), func(ctx flow.Context) error {
		var jobs []*flow.Future[int]
		for range 3 {
			jobs = append(jobs, ctx.Go(untilStopped, time.Minute))
		}
		for _, j := range jobs {
			if _, err := j.Await(ctx); err != nil {
				return err
			}
		}
		return nil
	})

	var from *workerConn
	var moves []overloadMove
	waitFor(t, "a worker with both slots in use and one with a slot free", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.bootTime = 0
		for _, w := range c.workers {
			if w.stats != nil && w.stats.Slots == 2 && w.load() == 2 {
				st := *w.stats
				st.Spare = true
				w.stats, from = &st, w
				moves = c.overloadMovesLocked(time.Now())
			}
		}
		return len(moves) > 0
	})
	c.handBackOverloaded(moves)
	waitFor(t, "the job to start on the other worker", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		p := c.pending[moves[0].job]
		return p != nil && p.worker != nil && p.worker != from && !p.started.IsZero()
	})
	waitFor(t, "the worker to report a slot fewer", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return from.stats.At.After(from.shedAt.Add(-shedCooldown)) && from.stats.Slots == 1
	})
}
