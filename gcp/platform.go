package gcp

import (
	"cmp"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/ligustah/wings"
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

// cores is how many physical cores its machines have.
func (p *gcpProvisioner) cores() int {
	cpus := int(p.cpus.Load())
	if f := family(p.cfg.MachineType); slices.Contains(withoutSMT, f) || slices.Contains(armFamilies, f) {
		return cpus
	}
	return max(1, cpus/2)
}

// Platform implements [wings.Platformed].
func (m *gcpMachine) Platform() string { return platformOf(m.cfg.MachineType) }

var _ wings.Platformed = (*gcpMachine)(nil)

// withWorkers drops the configs whose machine type runs no worker this binary
// carries; with none embedded, a worker can be compiled for any.
func withWorkers(cfgs []Config, embedded []string, log *slog.Logger) ([]Config, error) {
	if len(embedded) == 0 {
		return cfgs, nil
	}
	var out []Config
	skipped := map[string]bool{}
	for _, c := range cfgs {
		t := cmp.Or(c.MachineType, defaultMachineType)
		if slices.Contains(embedded, platformOf(t)) {
			out = append(out, c)
			continue
		}
		if !skipped[t] {
			skipped[t] = true
			log.Warn("wings: machine type skipped: this binary carries no worker for its CPU",
				"machine_type", t, "needs", platformOf(t), "embedded", embedded)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no machine type runs a worker this binary carries (%s); "+
			"rebuild with wings build -worker naming their platforms", strings.Join(embedded, ", "))
	}
	return out, nil
}
