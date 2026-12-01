package wings

import (
	"math"

	"github.com/ligustah/wings/flow"
)

// jobWeight is how many of a worker's slots one call of fn takes on machine m,
// which has slots of them: one, unless fn declares more of a resource than an
// even share of m holds, and never more than all of them.
func jobWeight(fn string, slots int, m MachineSize) int {
	r, _ := flow.ResourcesOf(fn)
	if slots <= 1 || r == (flow.Resources{}) {
		return 1
	}
	w := 1.0
	for _, d := range [][2]float64{{float64(m.CPUs), r.CPUs}, {float64(m.Cores), r.Cores}, {m.MemoryGB, r.MemoryGB}} {
		if have, need := d[0], d[1]; have > 0 && need > 0 {
			w = max(w, math.Ceil(need*float64(slots)/have-1e-9))
		}
	}
	return min(slots, int(w))
}

// sizeOf is the machine w runs on, as far as it has said.
func (w *workerConn) sizeOf() MachineSize {
	if w.stats == nil {
		return MachineSize{}
	}
	return MachineSize{CPUs: w.stats.CPUs, Cores: w.stats.Cores, MemoryGB: w.stats.MemoryGB}
}
