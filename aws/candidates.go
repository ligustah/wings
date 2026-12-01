package aws

import "strconv"

// Candidates is the instance types of n vCPUs that -aws.instance-type auto-n
// tries: compute-optimized, general-purpose and memory-heavy shapes of the
// current x86 and Graviton families. One a region does not sell, or of a CPU
// no embedded worker runs on, is passed over; nil when n has no EC2 size.
func Candidates(n int) []string {
	size := map[int]string{2: "large", 4: "xlarge"}[n]
	if n >= 8 && n%4 == 0 {
		size = strconv.Itoa(n/4) + "xlarge"
	}
	if size == "" {
		return nil
	}
	var out []string
	for _, gen := range []string{"8g", "7a", "7g", "7i", "6a", "6g", "6i"} {
		for _, shape := range []string{"c", "m", "r"} {
			out = append(out, shape+gen+"."+size)
		}
	}
	return out
}
