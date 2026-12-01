package cloud

import (
	"fmt"
	"slices"
	"testing"
)

// THE POINT: "auto" and "auto-N" stand for the provider's candidates of that
// many vCPUs, in place among the types named, each type once.
func TestAutoExpandsToCandidates(t *testing.T) {
	candidates := func(cpus int) []string { return []string{fmt.Sprintf("a-%d", cpus), fmt.Sprintf("b-%d", cpus)} }
	got, err := ExpandAuto([]string{"x", "auto", "a-8", "auto-16"}, candidates)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"x", "a-8", "b-8", "a-16", "b-16"}; !slices.Equal(got, want) {
		t.Errorf("expanded to %v, want %v", got, want)
	}
	for _, bad := range []string{"auto16", "auto-", "auto-0", "auto-x"} {
		if _, err := ExpandAuto([]string{bad}, candidates); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}
