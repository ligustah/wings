package wings

import (
	"bufio"
	"os"
	"strconv"
	"strings"
)

// cpuTimes is how much CPU time this machine has spent busy and in all, summed
// over its CPUs since boot, in clock ticks. Stolen time counts as busy: a
// hypervisor that takes it leaves nothing to fill.
func cpuTimes() (busy, total float64, ok bool) {
	f, err := os.Open("/proc/stat")
	if err != nil {
		return 0, 0, false
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	if !sc.Scan() {
		return 0, 0, false
	}
	return parseCPUTimes(sc.Text())
}

// parseCPUTimes reads /proc/stat's aggregate cpu line: user nice system idle
// iowait irq softirq steal, then guest times already counted in user.
func parseCPUTimes(line string) (busy, total float64, ok bool) {
	fields := strings.Fields(line)
	if len(fields) < 5 || fields[0] != "cpu" {
		return 0, 0, false
	}
	for i, f := range fields[1:min(len(fields), 9)] {
		v, err := strconv.ParseFloat(f, 64)
		if err != nil {
			return 0, 0, false
		}
		total += v
		if i != 3 && i != 4 {
			busy += v
		}
	}
	return busy, total, true
}
