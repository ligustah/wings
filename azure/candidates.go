package azure

import "fmt"

// Candidates is the VM sizes of n vCPUs that -azure.vm-size auto-n tries:
// compute-optimized, general-purpose and memory-heavy shapes of the current
// AMD, Intel and Arm (Cobalt, Ampere) families. A size the location or the
// subscription lacks, or of a CPU no embedded worker runs on, is passed over.
func Candidates(n int) []string {
	var out []string
	for _, f := range []string{
		"F%dals_v6", "F%das_v6", "F%dams_v6", "D%dals_v6", "D%das_v6", "E%das_v6",
		"D%dpls_v6", "D%dps_v6", "E%dps_v6",
		"D%dls_v6", "D%ds_v6", "E%ds_v6",
		"D%das_v5", "E%das_v5", "D%dpls_v5", "D%dps_v5", "E%dps_v5", "F%ds_v2",
	} {
		out = append(out, "Standard_"+fmt.Sprintf(f, n))
	}
	return out
}
