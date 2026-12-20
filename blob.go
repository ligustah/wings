package wings

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ligustah/durable_streams/dsclient"

	"github.com/ligustah/wings/flow"
)

// A blob (flow.PutBlob) is one stream, wings.blob.<sha256>: its bytes in chunk
// records, then a trailer naming the hash and size. Each copy is written in one
// transaction, so a reader sees whole copies only; a stream can hold more than
// one, and the first is the blob. Blobs are not tied to a run, job or worker and
// stay until PruneBlobs removes them.
//
// A worker writes a blob to its own storage and the pull brings it home. Off
// p2p, a worker that needs a blob it lacks creates wings.blobwant.<sha256>
// locally; the output mirror sees that and the coordinator pushes its copy
// there. In p2p the blob stream is a cluster stream every node reads.

const (
	blobPrefix     = "wings.blob."
	blobWantPrefix = "wings.blobwant."

	blobChunk = flow.ByteChunk
	// blobAppend is how many chunks go in one append, keeping each well under
	// maxMessage.
	blobAppend = 16
	blobPoll   = 100 * time.Millisecond
)

// blobWait is how long a read waits for a blob with no byte of it arriving. A
// var so tests can shorten it.
var blobWait = 2 * time.Minute

var blobMagic = [8]byte{'w', 'i', 'n', 'g', 's', 'b', 'l', 'b'}

func blobStream(b flow.Blob) string { return blobPrefix + b.String() }

func blobTrailer(b flow.Blob) []byte {
	out := make([]byte, 0, len(blobMagic)+len(b.SHA256)+8)
	out = append(out, blobMagic[:]...)
	out = append(out, b.SHA256[:]...)
	return binary.BigEndian.AppendUint64(out, uint64(b.Size))
}

// readBlob returns the first whole copy of b on client, or complete=false while
// none is there yet.
func readBlob(ctx context.Context, client *dsclient.Client, b flow.Blob) (data []byte, complete bool, err error) {
	r := blobRead{b: b}
	complete, err = r.next(ctx, client)
	return r.buf, complete, err
}

// blobRead reads a blob a call at a time, each going on from where the last
// stopped, so a copy still arriving is not read again from its start.
type blobRead struct {
	b    flow.Blob
	buf  []byte
	from int64
}

// next reads what has arrived since the last call and reports whether buf now
// holds the whole first copy.
func (r *blobRead) next(ctx context.Context, client *dsclient.Client) (complete bool, err error) {
	name := blobStream(r.b)
	if r.from == 0 {
		ok, err := flow.StreamAvailable(ctx, client, name)
		if err != nil || !ok {
			return false, err
		}
	}
	st, err := eventStream[flow.Bytes](client, name)
	if err != nil {
		return false, err
	}
	trailer := blobTrailer(r.b)
	if r.buf == nil {
		r.buf = make([]byte, 0, r.b.Size)
	}
	for {
		recs, err := st.Read(ctx, r.from, recordBatch)
		if err != nil {
			if errors.Is(err, dsclient.ErrStreamNotPlacedYet) || errors.Is(err, dsclient.ErrPartitionNotBuiltYet) {
				return false, nil
			}
			return false, fmt.Errorf("wings: read %s: %w", name, err)
		}
		if len(recs) == 0 {
			return false, nil
		}
		for _, rec := range recs {
			if int64(len(r.buf)) == r.b.Size {
				if !bytes.Equal(rec.Record, trailer) {
					return false, fmt.Errorf("wings: %s holds more than its %d bytes", name, r.b.Size)
				}
				return true, nil
			}
			r.from = rec.Offset + 1
			r.buf = append(r.buf, rec.Record...)
			if int64(len(r.buf)) > r.b.Size {
				return false, fmt.Errorf("wings: %s holds more than its %d bytes", name, r.b.Size)
			}
		}
	}
}

// writeBlob stores one copy of b on client in a single transaction, unless a
// whole copy is already there.
func writeBlob(ctx context.Context, client *dsclient.Client, producerID string, b flow.Blob, data []byte) error {
	if _, ok, err := readBlob(ctx, client, b); err != nil || ok {
		return err
	}
	name := blobStream(b)
	if err := ensureStream(ctx, client, name); err != nil {
		return err
	}
	st, err := eventStream[flow.Bytes](client, name)
	if err != nil {
		return err
	}
	producer, err := client.Producer(ctx, producerID)
	if err != nil {
		return fmt.Errorf("wings: store blob %s: %w", b, err)
	}
	tx, err := producer.Begin(ctx)
	if err != nil {
		return fmt.Errorf("wings: store blob %s: %w", b, err)
	}
	out := dsclient.Output(tx, st)
	var batch []flow.Bytes
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		_, err := patiently(ctx, turnedAway, func() ([]int64, error) { return out.Append(ctx, batch) })
		batch = batch[:0]
		return err
	}
	for off := 0; off < len(data); off += blobChunk {
		batch = append(batch, flow.Bytes(data[off:min(off+blobChunk, len(data))]))
		if len(batch) == blobAppend {
			if err := flush(); err != nil {
				_ = tx.Abort(ctx)
				return fmt.Errorf("wings: store blob %s: %w", b, err)
			}
		}
	}
	batch = append(batch, flow.Bytes(blobTrailer(b)))
	if err := flush(); err != nil {
		_ = tx.Abort(ctx)
		return fmt.Errorf("wings: store blob %s: %w", b, err)
	}
	if err := commitTx(ctx, tx); err != nil && !decided(err) {
		return fmt.Errorf("wings: store blob %s: %w", b, err)
	}
	return nil
}

// awaitBlob reads b from client, waiting for a copy still on its way for as
// long as its bytes keep arriving, and up to blobWait for each next one. want,
// when set, is called once before the first wait.
func awaitBlob(ctx context.Context, client *dsclient.Client, b flow.Blob, want func() error) ([]byte, error) {
	r := blobRead{b: b}
	have, since := 0, time.Now()
	asked := false
	for {
		ok, err := r.next(ctx, client)
		if err != nil {
			return nil, err
		}
		if ok {
			return r.buf, nil
		}
		if len(r.buf) > have {
			have, since = len(r.buf), time.Now()
		}
		if want != nil && !asked {
			if err := want(); err != nil {
				return nil, err
			}
			asked = true
		}
		if time.Since(since) >= blobWait {
			if have == 0 {
				return nil, fmt.Errorf("wings: blob %s has not arrived after %s; it was never stored, or it was pruned", b, blobWait)
			}
			return nil, fmt.Errorf("wings: blob %s stopped arriving: %d of its %d bytes came, then none for %s", b, have, b.Size, blobWait)
		}
		if err := pause(ctx, blobPoll); err != nil {
			return nil, err
		}
	}
}

// PutBlob implements [flow.BlobStore] for the coordinator's runs.
func (s *coordStore) PutBlob(ctx context.Context, b flow.Blob, data []byte) error {
	return writeBlob(ctx, s.client, "wings.blobput.coordinator."+b.String(), b, data)
}

// GetBlob implements [flow.BlobStore] for the coordinator's runs. A blob a
// worker stored comes home by the pull, so it may still be on its way.
func (s *coordStore) GetBlob(ctx context.Context, b flow.Blob) ([]byte, error) {
	return awaitBlob(ctx, s.client, b, nil)
}

// PutBlob implements [flow.BlobStore] for a worker's attempt.
func (h *historyStore) PutBlob(ctx context.Context, b flow.Blob, data []byte) error {
	n := h.txns.node
	return writeBlob(ctx, n.client, "wings.blobput."+streamPart(n.id)+"."+b.String(), b, data)
}

// GetBlob implements [flow.BlobStore] for a worker's attempt: its own copy, or,
// off p2p, the coordinator's pushed here on request.
func (h *historyStore) GetBlob(ctx context.Context, b flow.Blob) ([]byte, error) {
	n := h.txns.node
	var want func() error
	if !n.p2p {
		want = func() error { return ensureStream(ctx, n.client, blobWantPrefix+b.String()) }
	}
	return awaitBlob(ctx, n.client, b, want)
}

// pushBlob copies the coordinator's blob onto a worker that asked for it, once
// the coordinator has a whole copy.
func (c *Cluster) pushBlob(workerID, sum string) {
	shared, err := c.sharedClient()
	if err != nil {
		return
	}
	c.mu.Lock()
	var w *workerConn
	for _, cand := range c.workers {
		if cand.id == workerID {
			w = cand
		}
	}
	if w == nil || w.client == shared || w.blobPushes[sum] || c.closed {
		c.mu.Unlock()
		return
	}
	if w.blobPushes == nil {
		w.blobPushes = map[string]bool{}
	}
	w.blobPushes[sum] = true
	c.mu.Unlock()

	name := blobPrefix + sum
	w.wg.Go(func() {
		ctx, cancel := context.WithTimeout(w.ctx, blobWait)
		defer cancel()
		for {
			if ok, err := c.blobHome(ctx, shared, name); err == nil && ok {
				break
			}
			if pause(ctx, blobPoll) != nil {
				return
			}
		}
		err := w.client.RunMirror(w.ctx, pushPrefix+w.id+".blob."+sum, dsclient.MirrorSpec{
			From:             shared,
			Source:           name,
			Dest:             name,
			Create:           true,
			StopWhenCaughtUp: true,
			Batch:            blobAppend,
		})
		if err != nil && w.ctx.Err() == nil {
			c.log.Warn("wings: could not copy a blob to a worker", "worker", w.id, "blob", sum, "err", err)
		}
	})
}

// blobHome reports whether the coordinator holds a whole copy of the blob
// stream name, whose size it learns from the trailer.
func (c *Cluster) blobHome(ctx context.Context, client *dsclient.Client, name string) (bool, error) {
	ok, err := flow.StreamAvailable(ctx, client, name)
	if err != nil || !ok {
		return false, err
	}
	st, err := eventStream[flow.Bytes](client, name)
	if err != nil {
		return false, err
	}
	var from int64
	for {
		recs, err := st.Read(ctx, from, recordBatch)
		if err != nil || len(recs) == 0 {
			return false, err
		}
		for _, r := range recs {
			from = r.Offset + 1
			if len(r.Record) == len(blobMagic)+32+8 && bytes.HasPrefix(r.Record, blobMagic[:]) {
				return true, nil
			}
		}
	}
}

// pushedBlobTo reports whether a worker's copy of a blob was pushed to it, so
// its offsets say nothing about the pull.
func (c *Cluster) pushedBlobTo(w *workerConn, sum string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return w.blobPushes[sum]
}

// PruneBlobs removes every blob stored more than olderThan ago, on the
// coordinator and on the workers, and reports how many it removed. Blobs are
// otherwise kept for the life of [Config.Dir]. A run that reads a pruned blob
// fails, so prune only what no run will read again.
func (c *Cluster) PruneBlobs(ctx context.Context, olderThan time.Duration) (int, error) {
	shared, err := c.sharedClient()
	if err != nil {
		return 0, err
	}
	names, err := shared.ListStreams(ctx)
	if err != nil {
		return 0, fmt.Errorf("wings: list blobs: %w", err)
	}
	cutoff := time.Now().Add(-olderThan).UnixNano()
	var stale []string
	for _, name := range names {
		if !strings.HasPrefix(name, blobPrefix) {
			continue
		}
		st, err := eventStream[flow.Bytes](shared, name)
		if err != nil {
			return 0, err
		}
		recs, err := st.Read(ctx, 0, 1)
		if err != nil {
			return 0, fmt.Errorf("wings: read %s: %w", name, err)
		}
		if len(recs) == 0 || recs[0].Timestamp < cutoff {
			stale = append(stale, name)
		}
	}
	if len(stale) == 0 {
		return 0, nil
	}

	c.markDropped(stale)
	defer c.unmarkDropped(stale)
	for _, w := range c.fleet() {
		if w.client == shared {
			continue
		}
		for _, name := range stale {
			sum := strings.TrimPrefix(name, blobPrefix)
			for _, n := range []string{name, blobWantPrefix + sum} {
				if err := dropStream(ctx, w.client, n); err != nil {
					c.log.Warn("wings: could not prune a worker's blob", "worker", w.id, "stream", n, "err", err)
				}
			}
			c.mu.Lock()
			delete(w.blobPushes, sum)
			c.mu.Unlock()
		}
	}
	pruned := 0
	for _, name := range stale {
		if err := dropStream(ctx, shared, name); err != nil {
			return pruned, err
		}
		pruned++
	}
	return pruned, nil
}
