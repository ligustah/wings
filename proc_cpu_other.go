//go:build !unix && !windows

package wings

import "time"

func processCPU() (time.Duration, bool) { return 0, false }
