package wings

import (
	"unsafe"

	"golang.org/x/sys/windows"
)

var getSystemTimes = windows.NewLazySystemDLL("kernel32.dll").NewProc("GetSystemTimes")

// cpuTimes is how much CPU time this machine has spent busy and in all, summed
// over its CPUs since boot, in 100ns units.
func cpuTimes() (busy, total float64, ok bool) {
	var idle, kernel, user windows.Filetime
	if r, _, _ := getSystemTimes.Call(uintptr(unsafe.Pointer(&idle)), uintptr(unsafe.Pointer(&kernel)), uintptr(unsafe.Pointer(&user))); r == 0 {
		return 0, 0, false
	}
	ticks := func(f windows.Filetime) float64 { return float64(uint64(f.HighDateTime)<<32 | uint64(f.LowDateTime)) }
	// Kernel time includes idle time.
	total = ticks(kernel) + ticks(user)
	return total - ticks(idle), total, true
}
