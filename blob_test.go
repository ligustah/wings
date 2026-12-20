package wings

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/ligustah/durable_streams/broker/embed"
	"github.com/ligustah/durable_streams/dsclient"

	"github.com/ligustah/wings/flow"
)

func blobBytes(seed byte, n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = seed + byte(i*7)
	}
	return out
}

// blobSum reads a blob and returns its hash, so a test can check the bytes
// without carrying them back.
var blobSum = flow.Define(func(ctx flow.Context, b flow.Blob) ([32]byte, error) {
	data, err := b.Get(ctx)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(data), nil
}, flow.WithName("test.blobSum"))

// blobMake stores n bytes from seed as a blob on whichever worker runs it.
var blobMake = flow.Define(func(ctx flow.Context, seed int) (flow.Blob, error) {
	return flow.PutBlob(ctx, blobBytes(byte(seed), 3*blobChunk+123))
}, flow.WithName("test.blobMake"))

// THE POINT: a blob stored on one machine is read on others: one the workflow
// stores reaches the workers, and one a worker stores reaches the coordinator
// and the other workers, several chunks long, byte for byte.
func TestABlobCrossesMachines(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	t.Run("local", func(t *testing.T) {
		c := start(t, Config{Target: LocalProcess(), Workers: 2})
		crossBlobs(t, c)
		pushed := 0
		c.mu.Lock()
		for _, w := range c.workers {
			pushed += len(w.blobPushes)
		}
		c.mu.Unlock()
		if pushed == 0 {
			t.Fatal("no blob was pushed to a worker; the workers must have read them some other way")
		}

		n, err := c.PruneBlobs(t.Context(), 0)
		if err != nil {
			t.Fatalf("PruneBlobs: %v", err)
		}
		if n != 2 {
			t.Fatalf("pruned %d blobs, want the 2 stored", n)
		}
		if left := streamsWithPrefix(t, c, blobPrefix); left != 0 {
			t.Fatalf("%d blob streams are left on the coordinator after pruning", left)
		}
		for _, w := range c.fleet() {
			names, err := w.client.ListStreams(t.Context())
			if err != nil {
				t.Fatalf("list worker streams: %v", err)
			}
			for _, name := range names {
				if strings.HasPrefix(name, blobPrefix) || strings.HasPrefix(name, blobWantPrefix) {
					t.Errorf("worker %s still has %s after pruning", w.id, name)
				}
			}
		}
	})
	t.Run("p2p", func(t *testing.T) {
		c := start(t, Config{
			Target:  LocalProcess(),
			Workers: 2,
			Dir:     t.TempDir(),
			P2P:     &P2P{ReplicationFactor: 2},
			Logger:  quietP2PLogger(),
		})
		crossBlobs(t, c)
	})
}

func crossBlobs(t *testing.T, c *Cluster) {
	t.Helper()
	fromCoord := blobBytes(1, 2*blobChunk+5)
	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		b, err := flow.PutBlob(ctx, fromCoord)
		if err != nil {
			return err
		}
		var sums []*flow.Future[[32]byte]
		for range 4 {
			sums = append(sums, ctx.Go(blobSum, b))
		}
		for _, f := range sums {
			got, err := f.Await(ctx)
			if err != nil {
				return err
			}
			if got != sha256.Sum256(fromCoord) {
				t.Errorf("a worker read the workflow's blob as different bytes")
			}
		}

		made, err := ctx.Go(blobMake, 9).Await(ctx)
		if err != nil {
			return err
		}
		want := blobBytes(9, 3*blobChunk+123)
		here, err := made.Get(ctx)
		if err != nil {
			return err
		}
		if !bytes.Equal(here, want) {
			t.Errorf("the workflow read a worker's blob as different bytes")
		}
		sums = sums[:0]
		for range 4 {
			sums = append(sums, ctx.Go(blobSum, made))
		}
		for _, f := range sums {
			got, err := f.Await(ctx)
			if err != nil {
				return err
			}
			if got != sha256.Sum256(want) {
				t.Errorf("a worker read another worker's blob as different bytes")
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// THE POINT: a blob still arriving is waited for however long its copy takes,
// as long as its bytes keep coming: many fresh workers pulling large blobs over
// one slow uplink each take longer than blobWait, but none stalls for it. A
// copy that stops coming in fails once blobWait passes without a byte.
func TestABlobStillArrivingIsWaitedFor(t *testing.T) {
	defer func(w time.Duration) { blobWait = w }(blobWait)
	blobWait = 300 * time.Millisecond

	b, err := embed.StartInProcess(embed.InProcessConfig{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	client := dsclient.Wrap(b.Client())
	ctx := t.Context()

	data := blobBytes(3, 10*64)
	blob := flow.Blob{SHA256: sha256.Sum256(data), Size: int64(len(data))}
	if err := ensureStream(ctx, client, blobStream(blob)); err != nil {
		t.Fatal(err)
	}
	st, err := eventStream[flow.Bytes](client, blobStream(blob))
	if err != nil {
		t.Fatal(err)
	}
	trickle := func(chunks int) <-chan error {
		done := make(chan error, 1)
		go func() {
			for i := range chunks {
				if _, err := st.Append(ctx, []flow.Bytes{data[i*64 : (i+1)*64]}); err != nil {
					done <- err
					return
				}
				time.Sleep(blobWait / 3)
			}
			if chunks == 10 {
				_, err := st.Append(ctx, []flow.Bytes{blobTrailer(blob)})
				done <- err
				return
			}
			done <- nil
		}()
		return done
	}

	start := time.Now()
	done := trickle(10)
	got, err := awaitBlob(ctx, client, blob, nil)
	if err != nil {
		t.Fatalf("a blob arriving for %s, longer than blobWait, was given up on: %v", time.Since(start), err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("the blob read as different bytes")
	}

	stalled := blobBytes(4, 10*64)
	blob = flow.Blob{SHA256: sha256.Sum256(stalled), Size: int64(len(stalled))}
	data = stalled
	if err := ensureStream(ctx, client, blobStream(blob)); err != nil {
		t.Fatal(err)
	}
	if st, err = eventStream[flow.Bytes](client, blobStream(blob)); err != nil {
		t.Fatal(err)
	}
	done = trickle(4)
	if _, err := awaitBlob(ctx, client, blob, nil); err == nil || !strings.Contains(err.Error(), "stopped arriving") {
		t.Fatalf("a copy that stopped coming in was read as %v, want it to stop arriving", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
