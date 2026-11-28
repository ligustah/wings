package flow

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
)

// Blob refers to bytes stored once by [PutBlob]. It is a few dozen bytes, so
// pass it in a call's input or on a channel instead of the bytes themselves,
// and read them back where they are needed with [Blob.Get].
//
//	model, err := flow.PutBlob(ctx, weights)
//	for _, part := range parts {
//		ctx.Go(Score, ScoreInput{Model: model, Part: part})
//	}
type Blob struct {
	SHA256 [32]byte
	Size   int64
}

// String is the blob's hash in hex.
func (b Blob) String() string { return hex.EncodeToString(b.SHA256[:]) }

type blobJSON struct {
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

// MarshalJSON writes the hash as hex.
func (b Blob) MarshalJSON() ([]byte, error) {
	return json.Marshal(blobJSON{SHA256: b.String(), Size: b.Size})
}

// UnmarshalJSON reads what [Blob.MarshalJSON] writes.
func (b *Blob) UnmarshalJSON(p []byte) error {
	var j blobJSON
	if err := json.Unmarshal(p, &j); err != nil {
		return err
	}
	sum, err := hex.DecodeString(j.SHA256)
	if err != nil || len(sum) != len(b.SHA256) {
		return fmt.Errorf("flow: %q is not a blob hash", j.SHA256)
	}
	copy(b.SHA256[:], sum)
	b.Size = j.Size
	return nil
}

// BlobStore is a [Store] that can keep blobs. Optional: without it, [PutBlob]
// and [Blob.Get] fail.
type BlobStore interface {
	// PutBlob stores data as b, durably, before it returns. Storing a blob that is
	// already there may write nothing.
	PutBlob(ctx context.Context, b Blob, data []byte) error
	// GetBlob returns b's bytes, waiting for them while they are on their way to
	// this store.
	GetBlob(ctx context.Context, b Blob) ([]byte, error)
}

// PutBlob stores data once, keyed by its SHA-256, and returns a reference to
// it. The same bytes give the same Blob in any run. The bytes are stored before
// PutBlob returns, and a replay returns the recorded Blob without storing them
// again. Blobs outlive runs; the engine decides when they are removed.
func PutBlob(ctx Context, data []byte) (Blob, error) {
	t := threadFrom(ctx)
	if t == nil {
		return Blob{}, errors.New("flow: PutBlob called outside a Run")
	}
	bs, ok := t.run.store.(BlobStore)
	if !ok {
		return Blob{}, errors.New("flow: this run's store cannot keep blobs")
	}
	base := ctx.base()
	return ctx.Effect(func() (Blob, error) {
		b := Blob{SHA256: sha256.Sum256(data), Size: int64(len(data))}
		if err := bs.PutBlob(base, b, data); err != nil {
			return Blob{}, fmt.Errorf("flow: store blob %s: %w", b, err)
		}
		blobCache.add(b, slices.Clone(data))
		return b, nil
	})
}

// Get returns the blob's bytes. Nothing is recorded: the hash fixes them. The
// result is shared with other callers in this process, so do not modify it.
func (b Blob) Get(ctx Context) ([]byte, error) {
	if data, ok := blobCache.get(b); ok {
		return data, nil
	}
	t := threadFrom(ctx)
	if t == nil {
		return nil, errors.New("flow: Blob.Get called outside a Run")
	}
	bs, ok := t.run.store.(BlobStore)
	if !ok {
		return nil, errors.New("flow: this run's store cannot keep blobs")
	}
	data, err := bs.GetBlob(ctx.base(), b)
	if err != nil {
		return nil, fmt.Errorf("flow: read blob %s: %w", b, err)
	}
	if int64(len(data)) != b.Size || sha256.Sum256(data) != b.SHA256 {
		return nil, fmt.Errorf("flow: blob %s came back as %d bytes that do not match its hash", b, len(data))
	}
	blobCache.add(b, data)
	return data, nil
}

// blobCacheBytes bounds the blobs a process keeps in memory.
const blobCacheBytes = 256 << 20

var blobCache = newBlobLRU(blobCacheBytes)

// blobLRU keeps recently used blobs up to a total size, dropping the least
// recently used first.
type blobLRU struct {
	mu    sync.Mutex
	limit int64
	size  int64
	order *list.List
	byKey map[[32]byte]*list.Element
}

type blobEntry struct {
	key  [32]byte
	data []byte
}

func newBlobLRU(limit int64) *blobLRU {
	return &blobLRU{limit: limit, order: list.New(), byKey: map[[32]byte]*list.Element{}}
}

func (c *blobLRU) get(b Blob) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.byKey[b.SHA256]
	if !ok {
		return nil, false
	}
	c.order.MoveToFront(e)
	return e.Value.(*blobEntry).data, true
}

func (c *blobLRU) add(b Blob, data []byte) {
	if int64(len(data)) > c.limit {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.byKey[b.SHA256]; ok {
		c.order.MoveToFront(e)
		return
	}
	c.byKey[b.SHA256] = c.order.PushFront(&blobEntry{key: b.SHA256, data: data})
	c.size += int64(len(data))
	for c.size > c.limit {
		last := c.order.Back()
		ent := last.Value.(*blobEntry)
		c.order.Remove(last)
		delete(c.byKey, ent.key)
		c.size -= int64(len(ent.data))
	}
}
