package gcp

import (
	"slices"
	"strings"
)

// armFamilies are the machine families built on Arm CPUs.
var armFamilies = []string{"t2a", "c4a", "n4a"}

// family is a machine type's family, lower case: "c4a" of "c4a-standard-8".
func family(machineType string) string {
	f, _, _ := strings.Cut(machineType, "-")
	return strings.ToLower(f)
}

// platformOf is the GOOS/GOARCH a worker on machineType is built for.
func platformOf(machineType string) string {
	if slices.Contains(armFamilies, family(machineType)) {
		return "linux/arm64"
	}
	return "linux/amd64"
}

// defaultImage is the latest Debian 12 for machineType's CPU.
func defaultImage(machineType string) string {
	if platformOf(machineType) == "linux/arm64" {
		return "projects/debian-cloud/global/images/family/debian-12-arm64"
	}
	return "projects/debian-cloud/global/images/family/debian-12"
}

// defaultDiskType is a boot disk type machineType takes: the fourth generation
// takes only Hyperdisk, the third no standard persistent disk. Empty leaves it to
// Compute Engine.
func defaultDiskType(machineType string) string {
	f := family(machineType)
	switch {
	case len(f) >= 2 && f[1] == '4':
		return "hyperdisk-balanced"
	case len(f) >= 2 && f[1] == '3':
		return "pd-balanced"
	}
	return ""
}

// withoutSMT are the x86 machine families that run one thread a core; every
// Arm family does too.
var withoutSMT = []string{"t2d", "h3", "h4d"}

// coresOf is how many physical cores a machine of machineType with cpus vCPUs
// has.
func coresOf(machineType string, cpus int) int {
	if f := family(machineType); slices.Contains(withoutSMT, f) || slices.Contains(armFamilies, f) {
		return cpus
	}
	return max(1, cpus/2)
}
