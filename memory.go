package wings

import "sync"

// machineMemoryGB is this machine's memory in GiB as its OS reports it, a few
// percent under what its type lists; zero where it cannot be read.
var machineMemoryGB = sync.OnceValue(func() float64 { return float64(totalMemory()) / (1 << 30) })
