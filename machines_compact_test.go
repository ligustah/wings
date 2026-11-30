package wings

import "testing"

// THE POINT: the machine log is keyed by lease and a release is its lease's
// tombstone, so compaction keeps only the machines that may still exist.
func TestTheMachineLogIsKeyedByLease(t *testing.T) {
	c := start(t, Config{Workers: 1})
	for _, kind := range []string{machineIntent, machineReady, machineReleased} {
		if err := c.machines.write(t.Context(), machineRecord{Kind: kind, Lease: "lease-a", Worker: "w"}); err != nil {
			t.Fatal(err)
		}
	}
	recs, err := c.machines.stream.Read(t.Context(), 0, 16)
	if err != nil {
		t.Fatal(err)
	}
	var seen int
	for _, r := range recs {
		if r.Record.Lease != "lease-a" {
			continue
		}
		seen++
		if string(r.Key) != "lease-a" {
			t.Fatalf("%s record keyed %q, want its lease", r.Record.Kind, r.Key)
		}
		if r.Tombstone != (r.Record.Kind == machineReleased) {
			t.Fatalf("%s record tombstone %v; want only a release to be one", r.Record.Kind, r.Tombstone)
		}
	}
	if seen != 3 {
		t.Fatalf("read %d records of the lease, want 3", seen)
	}
	if left, err := c.machines.outstanding(t.Context()); err != nil || len(left) != 0 {
		t.Fatalf("outstanding %v, %v; want none once released", left, err)
	}
}
