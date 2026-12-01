package wings

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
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
		if got := workerSlots(tc.concurrency, tc.cpusPerJob, 0, tc.cpus, tc.cpus); got != tc.want {
			t.Errorf("workerSlots(%d, %g, %d) = %d, want %d", tc.concurrency, tc.cpusPerJob, tc.cpus, got, tc.want)
		}
	}

	env := map[string]string{}
	Config{CPUsPerJob: 2}.setSlotsEnv(env)
	for k, v := range env {
		t.Setenv(k, v)
	}
	if got, want := slotsFromEnv(), workerSlots(0, 2, 0, runtime.NumCPU(), physicalCores()); got != want {
		t.Fatalf("a remote worker told %v runs %d; want %d", env, got, want)
	}
}

// THE POINT: CoresPerJob counts a machine's physical cores, so a machine with
// two threads a core runs half the jobs of one its size without; it outranks
// CPUsPerJob, and a remote worker is told it.
func TestCoresPerJobSizesByPhysicalCores(t *testing.T) {
	smt := Config{CoresPerJob: 1, CPUsPerJob: 4}
	if got := smt.slots(8, 4); got != 4 {
		t.Errorf("8 threads on 4 cores: %d jobs, want 4", got)
	}
	if got := smt.slots(8, 8); got != 8 {
		t.Errorf("8 cores without SMT: %d jobs, want 8", got)
	}
	if got := (Config{CoresPerJob: 2}).slots(16, 8); got != 4 {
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

type sizedCloud struct {
	Provisioner
	slots func(cpus, cores int) int
}

func (s *sizedCloud) SizeJobs(slots func(cpus, cores int) int) { s.slots = slots }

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
	if got := cloud.slots(8, 4); got != 4 {
		t.Fatalf("an 8-CPU machine runs %d jobs, want 4", got)
	}
}
