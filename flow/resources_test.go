package flow

import "testing"

var (
	needsMemory = Define(func(Context, int) (int, error) { return 0, nil },
		WithName("needsMemory"), WithResources(Resources{CPUs: 1, MemoryGB: 6}))
	needsCores = Define(func(Context, int) (int, error) { return 0, nil },
		WithName("needsCores"), WithResources(Resources{Cores: 2, MemoryGB: 1}))
)

// THE POINT: what an executor sizes its machines by is, per resource, the most
// any defined function declares.
func TestLargestResourcesTakesEachResourcesMost(t *testing.T) {
	_, _ = needsMemory, needsCores
	got := LargestResources()
	if got.CPUs < 1 || got.Cores < 2 || got.MemoryGB < 6 {
		t.Errorf("largest %+v, want at least 1 CPU, 2 cores, 6 GiB", got)
	}
}
