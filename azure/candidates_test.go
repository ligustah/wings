package azure

import (
	"slices"
	"testing"
)

// THE POINT: auto spans AMD, Intel and Arm, and compute, general and memory
// shapes, at the size asked for.
func TestCandidatesSpanFamiliesAndShapes(t *testing.T) {
	got := Candidates(8)
	for _, want := range []string{"Standard_F8als_v6", "Standard_D8pls_v6", "Standard_E8s_v6", "Standard_D8as_v5"} {
		if !slices.Contains(got, want) {
			t.Errorf("candidates %v lack %s", got, want)
		}
	}
}
