package aws

import (
	"slices"
	"testing"
)

// THE POINT: auto spans x86 and Graviton and compute, general and memory
// shapes at the EC2 size of that many vCPUs, and nothing for a size EC2 lacks.
func TestCandidatesSpanFamiliesAndShapes(t *testing.T) {
	got := Candidates(8)
	for _, want := range []string{"c7a.2xlarge", "m8g.2xlarge", "r7i.2xlarge"} {
		if !slices.Contains(got, want) {
			t.Errorf("candidates %v lack %s", got, want)
		}
	}
	if got := Candidates(2); !slices.Contains(got, "c7g.large") {
		t.Errorf("2 vCPUs: %v, want .large", got)
	}
	if got := Candidates(32); !slices.Contains(got, "m7a.8xlarge") {
		t.Errorf("32 vCPUs: %v, want .8xlarge", got)
	}
	if got := Candidates(3); got != nil {
		t.Errorf("3 vCPUs: %v, want none", got)
	}
}
