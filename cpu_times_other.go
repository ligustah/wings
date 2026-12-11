//go:build !linux && !windows

package wings

func cpuTimes() (busy, total float64, ok bool) { return 0, 0, false }
