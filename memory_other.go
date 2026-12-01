//go:build !linux && !darwin && !windows

package wings

func totalMemory() uint64 { return 0 }
