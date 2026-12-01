package gcp

import "strconv"

// Candidates is the machine types of n vCPUs that -gcp.machine-type auto-n
// tries: compute-optimized, general-purpose and memory-heavy shapes of the
// current x86 and Arm families. A zone that does not sell one, or a type of a
// CPU no embedded worker runs on, is passed over.
func Candidates(n int) []string {
	shapes := []string{"highcpu", "standard", "highmem"}
	families := map[string][]string{
		"c4": shapes, "c4d": shapes, "c4a": shapes, "n4": shapes, "c3d": shapes,
		"c2d": shapes, "n2d": shapes, "e2": shapes, "t2d": {"standard"}, "t2a": {"standard"},
	}
	var out []string
	for _, f := range []string{"c4", "c4d", "c4a", "n4", "c3d", "c2d", "n2d", "t2d", "t2a", "e2"} {
		for _, s := range families[f] {
			out = append(out, f+"-"+s+"-"+strconv.Itoa(n))
		}
	}
	return out
}
