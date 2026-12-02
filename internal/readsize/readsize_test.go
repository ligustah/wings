package readsize

import "testing"

func TestReadsStayNearTheTargetAfterOneLargeRecord(t *testing.T) {
	s := Sizer{Max: 256, Target: 4 << 20}
	if n := s.Next(); n != 1 {
		t.Fatalf("before any record: %d, want 1", n)
	}
	s.Saw(100)
	if n := s.Next(); n != 256 {
		t.Fatalf("after small records: %d, want the max", n)
	}
	s.Saw(6 << 20)
	s.Saw(100)
	if n := s.Next(); n != 1 {
		t.Fatalf("after a record over the target: %d, want 1", n)
	}
}
