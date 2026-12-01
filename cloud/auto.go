package cloud

import (
	"fmt"
	"strconv"
	"strings"
)

// DefaultAutoCPUs is the machine size "auto" stands for in [ExpandAuto].
const DefaultAutoCPUs = 8

// ExpandAuto replaces each "auto" or "auto-N" in types with candidates(N),
// N vCPUs, DefaultAutoCPUs for a bare "auto"; other names stay as they are, in
// place. A type listed twice is kept once.
func ExpandAuto(types []string, candidates func(cpus int) []string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	add := func(t string) {
		if !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	for _, t := range types {
		n, ok := strings.CutPrefix(t, "auto")
		if !ok {
			add(t)
			continue
		}
		cpus := DefaultAutoCPUs
		if n != "" {
			v, err := strconv.Atoi(strings.TrimPrefix(n, "-"))
			if err != nil || !strings.HasPrefix(n, "-") || v < 1 {
				return nil, fmt.Errorf("%q: want auto or auto-<vCPUs>, e.g. auto-16", t)
			}
			cpus = v
		}
		for _, c := range candidates(cpus) {
			add(c)
		}
	}
	return out, nil
}
