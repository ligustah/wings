package wings

import (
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
		if got := workerSlots(tc.concurrency, tc.cpusPerJob, tc.cpus); got != tc.want {
			t.Errorf("workerSlots(%d, %g, %d) = %d, want %d", tc.concurrency, tc.cpusPerJob, tc.cpus, got, tc.want)
		}
	}

	env := map[string]string{}
	Config{CPUsPerJob: 2}.setSlotsEnv(env)
	for k, v := range env {
		t.Setenv(k, v)
	}
	if got, want := slotsFromEnv(), workerSlots(0, 2, runtime.NumCPU()); got != want {
		t.Fatalf("a remote worker told %v runs %d; want %d", env, got, want)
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
