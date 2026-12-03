package wings

import (
	"strings"
	"time"
)

// foldCursorStream holds how far the relay has folded each open channel stream,
// so a restarted coordinator carries on from there rather than re-reading every
// value since the channel opened.
const foldCursorStream = statePrefix + "foldcursors"

// foldCursorEvery bounds how often a fold records where it got to; a restart
// re-reads at most what came after.
const foldCursorEvery = 5 * time.Second

// foldCursor is one channel stream folded up to From: Count is what the records
// before it add to the channel's counts (values on a value stream, consumes on a
// consume stream). Gone marks one whose channel no longer needs it.
type foldCursor struct {
	Stream string `json:"stream"`
	Key    string `json:"key"`
	From   int64  `json:"from"`
	Count  uint64 `json:"count"`
	Gone   bool   `json:"gone,omitempty"`
}

func (r foldCursor) stateKey() string { return r.Stream }
func (r foldCursor) removed() bool    { return r.Gone }

func goneCursor(stream string) foldCursor { return foldCursor{Stream: stream, Gone: true} }

// loadFoldCursors reads where a previous coordinator's folds got to.
func (c *Cluster) loadFoldCursors() {
	recs, err := c.foldCursors.latest(c.ctx)
	if err != nil {
		c.log.Warn("wings: could not read where the channel folds got to; folding from the start instead", "err", err)
		return
	}
	r := c.relay
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rec := range recs {
		r.cursors[rec.Stream] = rec
	}
}

// foldCursorOf is where the fold of stream starts: its recorded cursor, or the
// stream's start.
func (c *Cluster) foldCursorOf(stream string) foldCursor {
	r := c.relay
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cursors[stream]
}

// recordFoldCursor notes that stream, of the channel under key, is folded up to
// from, the records before it adding count. A closed channel needs none.
func (c *Cluster) recordFoldCursor(key, stream string, from int64, count uint64) {
	cur := foldCursor{Stream: stream, Key: key, From: from, Count: count}
	r := c.relay
	r.mu.Lock()
	if r.closedKeys[key] {
		r.mu.Unlock()
		return
	}
	r.cursors[stream] = cur
	c.foldCursors.put(cur)
	r.mu.Unlock()
}

// forgetFoldCursors drops the cursors of the channel under key, which is closed
// or gone.
func (c *Cluster) forgetFoldCursors(key string) {
	part := strings.TrimPrefix(key, chanPrefix)
	r := c.relay
	for _, stream := range []string{chanvalPrefix + part, chanconsPrefix + part} {
		r.mu.Lock()
		_, known := r.cursors[stream]
		delete(r.cursors, stream)
		r.mu.Unlock()
		if known {
			c.foldCursors.remove(stream)
		}
	}
}

// forgetCursorsAbsent drops the cursors of channels none of whose streams are
// among present, the keys of every channel stream on storage.
func (c *Cluster) forgetCursorsAbsent(present []string) {
	on := make(map[string]bool, len(present))
	for _, key := range present {
		on[key] = true
	}
	r := c.relay
	r.mu.Lock()
	gone := map[string]bool{}
	for _, cur := range r.cursors {
		if !on[cur.Key] {
			gone[cur.Key] = true
		}
	}
	r.mu.Unlock()
	for key := range gone {
		c.forgetFoldCursors(key)
	}
}
