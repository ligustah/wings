package gcp

import (
	"log/slog"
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

// THE POINT: a machine type whose CPU no embedded worker runs on is never
// launched, and a binary that carries none launches any.
func TestMachineTypesWithoutAWorkerAreSkipped(t *testing.T) {
	cfgs := fallbacks(Config{}, []string{"z-a", "z-b"}, []string{"c4a-standard-4", "n4-standard-4"})
	log := slog.New(slog.DiscardHandler)

	got, err := withWorkers(cfgs, []string{"linux/amd64"}, log)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range got {
		if c.MachineType != "n4-standard-4" {
			t.Errorf("%s kept with only an amd64 worker embedded", c.MachineType)
		}
	}
	if len(got) != 2 {
		t.Errorf("%d configs kept, want n4 in both zones", len(got))
	}

	if got, _ := withWorkers(cfgs, []string{"linux/amd64", "linux/arm64"}, log); len(got) != 4 {
		t.Errorf("%d configs kept with both workers embedded, want all 4", len(got))
	}
	if got, _ := withWorkers(cfgs, nil, log); len(got) != 4 {
		t.Errorf("%d configs kept with no worker embedded, want all 4", len(got))
	}
	if _, err := withWorkers(cfgs[:2], []string{"linux/amd64"}, log); err == nil || !strings.Contains(err.Error(), "-worker") {
		t.Errorf("only Arm types with an amd64 worker: %v, want a refusal naming -worker", err)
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
		p := New(Config{MachineType: typ}).(*gcpProvisioner)
		p.cpus.Store(8)
		if got := p.cores(); got != want {
			t.Errorf("%s: %d cores, want %d", typ, got, want)
		}
	}
}
