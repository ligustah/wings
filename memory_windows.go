package wings

import (
	"unsafe"

	"golang.org/x/sys/windows"
)

var globalMemoryStatusEx = windows.NewLazySystemDLL("kernel32.dll").NewProc("GlobalMemoryStatusEx")

func totalMemory() uint64 { total, _ := memoryStatus(); return total }

// availableMemory is how many bytes of memory this machine can still hand out
// without paging; zero when it cannot be read.
func availableMemory() uint64 { _, avail := memoryStatus(); return avail }

func memoryStatus() (total, avail uint64) {
	var status struct {
		length, memoryLoad                uint32
		totalPhys, availPhys              uint64
		totalPageFile, availPageFile      uint64
		totalVirtual, availVirtual, extra uint64
	}
	status.length = uint32(unsafe.Sizeof(status))
	if ok, _, _ := globalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&status))); ok == 0 {
		return 0, 0
	}
	return status.totalPhys, status.availPhys
}
