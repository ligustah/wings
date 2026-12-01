package gcp

import (
	"slices"
	"testing"
)

// THE POINT: auto spans x86 and Arm, and compute, general and memory shapes.
func TestCandidatesSpanFamiliesAndShapes(t *testing.T) {
	got := Candidates(8)
	for _, want := range []string{"c4-highcpu-8", "c4a-standard-8", "n4-highmem-8", "t2d-standard-8"} {
		if !slices.Contains(got, want) {
			t.Errorf("candidates %v lack %s", got, want)
		}
	}
}
