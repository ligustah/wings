package wings

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/ligustah/wings/flow"
)

// THE POINT: with no fixed concurrency, each worker gives every thread
// CPUsPerJob CPUs of its own machine — rounded down, at least one thread — so a
// mixed fleet fills each by its size.
func TestCPUsPerJobSizesEachWorkerByItsMachine(t *testing.T) {
	for _, tc := range []struct {
		concurrency int
		cpusPerJob  float64
		cpus, want  int
	}{
		{0, 0, 8, 8},
		{0, 2, 8, 4},
		{0, 0.5, 8, 16},
		{0, 2, 3, 1},
		{0, 4, 2, 1},
		{0, 1.5, 6, 4},
		{3, 2, 32, 3},
	} {
		c := Config{Concurrency: tc.concurrency, CPUsPerJob: tc.cpusPerJob}
		if got := c.slots(MachineSize{CPUs: tc.cpus, Cores: tc.cpus}); got != tc.want {
			t.Errorf("workerSlots(%d, %g, %d) = %d, want %d", tc.concurrency, tc.cpusPerJob, tc.cpus, got, tc.want)
		}
	}

	env := map[string]string{}
	Config{CPUsPerJob: 2}.setSlotsEnv(env)
	for k, v := range env {
		t.Setenv(k, v)
	}
	if got, want := slotsFromEnv(), (Config{CPUsPerJob: 2}).slots(thisMachine()); got != want {
		t.Fatalf("a remote worker told %v runs %d; want %d", env, got, want)
	}
}

// THE POINT: CoresPerJob counts a machine's physical cores, so a machine with
// two threads a core runs half the jobs of one its size without; it outranks
// CPUsPerJob, and a remote worker is told it.
func TestCoresPerJobSizesByPhysicalCores(t *testing.T) {
	smt := Config{CoresPerJob: 1, CPUsPerJob: 4}
	if got := smt.slots(MachineSize{CPUs: 8, Cores: 4}); got != 4 {
		t.Errorf("8 threads on 4 cores: %d jobs, want 4", got)
	}
	if got := smt.slots(MachineSize{CPUs: 8, Cores: 8}); got != 8 {
		t.Errorf("8 cores without SMT: %d jobs, want 8", got)
	}
	if got := (Config{CoresPerJob: 2}).slots(MachineSize{CPUs: 16, Cores: 8}); got != 4 {
		t.Errorf("2 cores a job on 8: %d, want 4", got)
	}

	env := map[string]string{}
	Config{CoresPerJob: 1}.setSlotsEnv(env)
	for k, v := range env {
		t.Setenv(k, v)
	}
	if got, want := slotsFromEnv(), physicalCores(); got != want {
		t.Fatalf("a remote worker told %v runs %d; want one a core, %d", env, got, want)
	}
}

// THE POINT: a machine runs as many jobs as its scarcest resource holds: memory
// per job caps a machine with CPUs to spare, an activity declaring more than the
// settings raises them, and a remote worker is told the whole shape.
func TestMemoryPerJobCapsAMachinesJobs(t *testing.T) {
	m := MachineSize{CPUs: 8, Cores: 4, MemoryGB: 16}
	for _, tc := range []struct {
		name     string
		cfg      Config
		declared flow.Resources
		want     int
	}{
		{"CPUs only", Config{}, flow.Resources{}, 8},
		{"memory binds", Config{MemoryPerJob: 6}, flow.Resources{}, 2},
		{"CPUs bind", Config{CPUsPerJob: 4, MemoryPerJob: 2}, flow.Resources{}, 2},
		{"an activity needs more memory", Config{MemoryPerJob: 2}, flow.Resources{MemoryGB: 5}, 3},
		{"an activity needs cores", Config{}, flow.Resources{Cores: 2}, 2},
		{"concurrency wins", Config{Concurrency: 6, MemoryPerJob: 16}, flow.Resources{}, 6},
		{"more than the machine", Config{MemoryPerJob: 32}, flow.Resources{}, 1},
	} {
		if got := workerSlots(tc.cfg.Concurrency, tc.cfg.shapeWith(tc.declared), m); got != tc.want {
			t.Errorf("%s: %d jobs, want %d", tc.name, got, tc.want)
		}
	}
	if got := workerSlots(0, (Config{MemoryPerJob: 6}).shapeWith(flow.Resources{}), MachineSize{CPUs: 8, Cores: 8}); got != 8 {
		t.Errorf("memory unknown: %d jobs, want memory left out, 8", got)
	}
	if got := (Config{MemoryPerJob: 32}).jobsOn(m); got != 0 {
		t.Errorf("a provider asked about a machine too small for a job is told %d, want 0", got)
	}
	if got := (Config{MemoryPerJob: 16}).jobsOn(m); got != 1 {
		t.Errorf("a job exactly the machine's memory: %d, want 1", got)
	}

	env := map[string]string{}
	Config{CoresPerJob: 1, MemoryPerJob: 3}.setSlotsEnv(env)
	if env[envCoresPerJob] != "1" || env[envMemPerJob] != "3" || env[envCPUsPerJob] != "" {
		t.Fatalf("env %v, want cores and memory per job", env)
	}
	for k, v := range env {
		t.Setenv(k, v)
	}
	if got, want := slotsFromEnv(), (Config{CoresPerJob: 1, MemoryPerJob: 3}).slots(thisMachine()); got != want {
		t.Fatalf("a remote worker told %v runs %d; want %d", env, got, want)
	}
	if machineMemoryGB() <= 0 {
		t.Error("this machine's memory could not be read")
	}
}

// THE POINT: a core's hardware threads are counted once, and a machine whose
// sysfs says nothing counts its CPUs.
func TestCoresAreCountedFromThreadSiblings(t *testing.T) {
	dir := t.TempDir()
	for cpu, siblings := range []string{"0,4", "1,5", "2,6", "3,7", "0,4", "1,5", "2,6", "3,7"} {
		topo := filepath.Join(dir, fmt.Sprintf("cpu%d", cpu), "topology")
		if err := os.MkdirAll(topo, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(topo, "thread_siblings_list"), []byte(siblings+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if got := countCores(dir, 8); got != 4 {
		t.Errorf("8 threads two a core: %d cores, want 4", got)
	}
	if got := countCores(t.TempDir(), 6); got != 6 {
		t.Errorf("no topology: %d, want the 6 CPUs", got)
	}
}

// THE POINT: when workers size themselves, the autoscaler takes a new one to
// carry what the largest live one does, not a single job — else a backlog of
// ten launches ten machines that could each run four.
func TestAutoscalingSizesNewWorkersByTheLiveOnes(t *testing.T) {
	c := &Cluster{slotsPerWorkerVary: true}
	if n := c.largestWorkerLocked(); n != 1 {
		t.Fatalf("with no workers, %d; want 1", n)
	}
	small := &workerConn{id: "small", stats: &workerStats{Slots: 2}}
	large := &workerConn{id: "large", stats: &workerStats{Slots: 8}}
	c.workers = []*workerConn{small, large}
	if n := c.largestWorkerLocked(); n != 8 {
		t.Fatalf("got %d; want the largest live worker's 8", n)
	}
}

// THE POINT: a worker still adding slots is taken to reach the most it may, so a
// backlog first brings up only the workers needed even then, and the rest once
// the live ones have shown what they hold. Workers of different sizes each count
// for what they hold themselves.
func TestAScaleUpCountsOnWhatWorkersMayGrowTo(t *testing.T) {
	fleet := func(n, slots, most int) (ws []*workerConn) {
		for range n {
			ws = append(ws, &workerConn{stats: &workerStats{Slots: slots, MaxSlots: most}})
		}
		return ws
	}
	for _, tc := range []struct {
		name              string
		workers           []*workerConn
		outstanding, want int
	}{
		{"one, growing", fleet(1, 4, 10), 118, 12},
		{"all growing", fleet(12, 4, 10), 118, 12},
		{"settled at 8", fleet(12, 8, 8), 118, 15},
		{"settled and enough", fleet(15, 8, 8), 118, 15},
		{"fewer jobs", fleet(15, 8, 8), 60, 8},
		{"one big, the rest small", append(fleet(7, 8, 8), fleet(1, 16, 16)...), 118, 11},
		{"not said yet", append(fleet(1, 8, 8), &workerConn{}), 16, 2},
		{"at the ceiling", fleet(12, 8, 8), 1000, 24},
	} {
		c := &Cluster{workers: tc.workers}
		s := Scaling{Min: 1, Max: 24, JobsPerWorker: c.largestWorkerLocked()}
		if got := c.wantVaryingLocked(s, tc.outstanding); got != tc.want {
			t.Errorf("%s: want %d workers for %d jobs, got %d", tc.name, tc.want, tc.outstanding, got)
		}
	}
}

type sizedCloud struct {
	Provisioner
	slots func(MachineSize) int
}

func (s *sizedCloud) SizeJobs(slots func(MachineSize) int) { s.slots = slots }

// THE POINT: a provider that weighs its machine types by what a job costs is
// told how many jobs a machine of each size runs, as the workers will size
// themselves.
func TestAJobSizedProviderIsToldHowManyJobsAMachineRuns(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	cloud := &sizedCloud{Provisioner: newFakeCloud(t).provisioner()}
	c, err := Start(t.Context(), Config{Target: Remote(cloud), Workers: 1, CPUsPerJob: 2, Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := c.Stop(t.Context()); err != nil {
		t.Errorf("Stop: %v", err)
	}
	if cloud.slots == nil {
		t.Fatal("the provider was never told how jobs are sized")
	}
	if got := cloud.slots(MachineSize{CPUs: 8, Cores: 4}); got != 4 {
		t.Fatalf("an 8-CPU machine runs %d jobs, want 4", got)
	}
}
