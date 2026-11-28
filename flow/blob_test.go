package flow_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/ligustah/wings/flow"
)

// countingBlobs is a MemStore that counts blob puts and gets.
type countingBlobs struct {
	*flow.MemStore
	puts, gets atomic.Int32
}

func (s *countingBlobs) PutBlob(ctx context.Context, b flow.Blob, data []byte) error {
	s.puts.Add(1)
	return s.MemStore.PutBlob(ctx, b, data)
}

func (s *countingBlobs) GetBlob(ctx context.Context, b flow.Blob) ([]byte, error) {
	s.gets.Add(1)
	return s.MemStore.GetBlob(ctx, b)
}

// THE POINT: a blob is stored once and a retry replays the recorded reference
// instead of storing it again; the bytes read back are the bytes put.
func TestPutBlobIsRecordedAndReplayed(t *testing.T) {
	store := &countingBlobs{MemStore: flow.NewMemStore()}
	data := bytes.Repeat([]byte("weights "), 1000)
	var refs []flow.Blob

	err := flow.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		b, err := flow.PutBlob(ctx, data)
		if err != nil {
			return err
		}
		refs = append(refs, b)
		got, err := b.Get(ctx)
		if err != nil {
			return err
		}
		if !bytes.Equal(got, data) {
			t.Fatal("the blob read back differs from what was put")
		}
		if len(refs) == 1 {
			return errors.New("fail once")
		}
		return nil
	}, flow.WithStore(store), flow.Backoff(0, 0))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if n := store.puts.Load(); n != 1 {
		t.Fatalf("the blob was stored %d times, want once", n)
	}
	if len(refs) != 2 || refs[0] != refs[1] {
		t.Fatalf("got references %v; the retry must replay the first", refs)
	}
	if refs[0].Size != int64(len(data)) {
		t.Fatalf("Size = %d, want %d", refs[0].Size, len(data))
	}
}

// THE POINT: a blob read in another run comes from the store once and from the
// process's cache after that.
func TestBlobGetIsCachedInProcess(t *testing.T) {
	store := &countingBlobs{MemStore: flow.NewMemStore()}
	data := []byte("snapshot for the cache test")
	var ref flow.Blob
	if err := flow.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		var err error
		ref, err = flow.PutBlob(ctx, data)
		return err
	}, flow.WithStore(store)); err != nil {
		t.Fatalf("put: %v", err)
	}
	for range 3 {
		if err := flow.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
			got, err := ref.Get(ctx)
			if err == nil && !bytes.Equal(got, data) {
				t.Fatal("the blob read back differs from what was put")
			}
			return err
		}, flow.WithStore(store)); err != nil {
			t.Fatalf("get: %v", err)
		}
	}
	if n := store.gets.Load(); n != 0 {
		t.Fatalf("the store was asked %d times; the put should have cached it", n)
	}
}

// THE POINT: a Blob travels as JSON, so it can sit in a call's input.
func TestBlobRoundTripsAsJSON(t *testing.T) {
	err := flow.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		b, err := flow.PutBlob(ctx, []byte("x"))
		if err != nil {
			return err
		}
		enc, err := json.Marshal(b)
		if err != nil {
			return err
		}
		var back flow.Blob
		if err := json.Unmarshal(enc, &back); err != nil {
			return err
		}
		if back != b {
			t.Fatalf("%s came back as %v", enc, back)
		}
		return nil
	}, flow.WithStore(flow.NewMemStore()))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// THE POINT: a store that cannot keep blobs says so instead of losing the data.
func TestPutBlobNeedsABlobStore(t *testing.T) {
	err := flow.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		_, err := flow.PutBlob(ctx, []byte("x"))
		return err
	}, flow.WithStore(struct{ flow.Store }{flow.NewMemStore()}), flow.Once())
	if err == nil {
		t.Fatal("PutBlob succeeded on a store that cannot keep blobs")
	}
}
