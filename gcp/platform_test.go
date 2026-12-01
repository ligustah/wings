package gcp

import (
	"strings"
	"testing"
)

// THE POINT: an Arm machine type boots the arm64 Debian and takes the arm64
// worker, and every type gets a boot disk it accepts.
func TestEachMachineTypeGetsAnImageAndDiskItTakes(t *testing.T) {
	for _, tc := range []struct {
		machineType, platform, image, disk string
	}{
		{"c4a-standard-8", "linux/arm64", "debian-12-arm64", "hyperdisk-balanced"},
		{"n4a-standard-4", "linux/arm64", "debian-12-arm64", "hyperdisk-balanced"},
		{"t2a-standard-4", "linux/arm64", "debian-12-arm64", ""},
		{"n4-standard-8", "linux/amd64", "debian-12", "hyperdisk-balanced"},
		{"c4d-highcpu-16", "linux/amd64", "debian-12", "hyperdisk-balanced"},
		{"c3-highcpu-8", "linux/amd64", "debian-12", "pd-balanced"},
		{"n2d-standard-8", "linux/amd64", "debian-12", ""},
		{"", "linux/amd64", "debian-12", ""},
	} {
		c := Config{MachineType: tc.machineType}.withDefaults()
		if p := platformOf(c.MachineType); p != tc.platform {
			t.Errorf("%s: platform %s, want %s", c.MachineType, p, tc.platform)
		}
		if !strings.HasSuffix(c.SourceImage, "/family/"+tc.image) {
			t.Errorf("%s: image %s, want family %s", c.MachineType, c.SourceImage, tc.image)
		}
		if c.DiskType != tc.disk {
			t.Errorf("%s: disk %q, want %q", c.MachineType, c.DiskType, tc.disk)
		}
	}
	if c := (Config{MachineType: "c4a-standard-8", SourceImage: "mine", DiskType: "hyperdisk-throughput"}).withDefaults(); c.SourceImage != "mine" || c.DiskType != "hyperdisk-throughput" {
		t.Errorf("an image and disk given were replaced: %s %s", c.SourceImage, c.DiskType)
	}
}

// THE POINT: a machine type's cores are its vCPUs over its threads a core, two
// on most x86 families and one on Arm and the HPC and t2d families.
func TestMachineTypesKnowTheirCores(t *testing.T) {
	for typ, want := range map[string]int{
		"n4-standard-8":  4,
		"c4d-highcpu-8":  4,
		"e2-standard-8":  4,
		"c4a-standard-8": 8,
		"t2a-standard-8": 8,
		"t2d-standard-8": 8,
	} {
		if got := coresOf(typ, 8); got != want {
			t.Errorf("%s: %d cores, want %d", typ, got, want)
		}
	}
}
