package wings

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
)

// physicalCores is how many CPU cores this machine has, a core's hardware
// threads counted once; runtime.NumCPU where Linux's sysfs cannot tell.
var physicalCores = sync.OnceValue(func() int { return countCores("/sys/devices/system/cpu", runtime.NumCPU()) })

// countCores counts the distinct sets of thread siblings under a sysfs cpu
// directory, at most cpus of them, or cpus when there are none to read.
func countCores(sysCPU string, cpus int) int {
	paths, _ := filepath.Glob(filepath.Join(sysCPU, "cpu[0-9]*", "topology", "thread_siblings_list"))
	cores := map[string]bool{}
	for _, p := range paths {
		if b, err := os.ReadFile(p); err == nil {
			cores[strings.TrimSpace(string(b))] = true
		}
	}
	if len(cores) == 0 {
		return cpus
	}
	return min(cpus, len(cores))
}
