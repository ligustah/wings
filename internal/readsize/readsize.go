// Package readsize picks how many records a stream read asks for, so that one
// read's decoded records stay near a byte target whatever size they are.
package readsize

// BatchBytes is the byte target for a read that follows a stream: a record
// larger than it is read alone.
const BatchBytes = 4 << 20

// Sizer sizes reads from the largest record seen so far. A stream's records can
// differ by orders of magnitude, so an average would let one read decode a
// batch's worth of its largest. It asks for one record until it has seen one.
type Sizer struct {
	Max     int // records a read may ask for
	Target  int // bytes a read should come to
	largest int
}

// Next is how many records the next read should ask for.
func (s *Sizer) Next() int {
	if s.largest == 0 {
		return 1
	}
	return min(s.Max, max(1, s.Target/s.largest))
}

// Saw notes one record of size bytes.
func (s *Sizer) Saw(size int) {
	s.largest = max(s.largest, size, 1)
}
