package wings

import (
	"testing"
	"time"
)

func TestProcessCPUAdvancesUnderLoad(t *testing.T) {
	before, ok := processCPU()
	if !ok {
		t.Skip("no process CPU time on this platform")
	}
	for end := time.Now().Add(200 * time.Millisecond); time.Now().Before(end); {
	}
	after, _ := processCPU()
	if after-before < 50*time.Millisecond {
		t.Errorf("CPU advanced %s over a 200ms spin", after-before)
	}
}
