package wings

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/ligustah/durable_streams/dsclient"
	"github.com/ligustah/wings/flow"
)

// statePrefix names the coordinator's key-compacted state streams: each keeps
// the latest record per key, and a removed key is a tombstone.
const statePrefix = "wings.state."

// stateAppend bounds one append of state records, so a cluster that cannot
// take the write (a replica it waits on is gone) holds nobody up for long.
const stateAppend = 10 * time.Second

// stateRecord is a record of a [stateStore]: the latest one per key is the
// state, and one that says removed tombstones its key.
type stateRecord interface {
	stateKey() string
	removed() bool
}

// stateStore is one key-compacted stream of coordinator state. It writes records
// in the order they are queued, batching whatever queued meanwhile into one
// append. A caller about to act on what a record says waits for its write first.
type stateStore[T stateRecord] struct {
	name   string
	stream *dsclient.Stream[T]
	log    *slog.Logger
	// tombstone is the record that removes a key.
	tombstone func(key string) T
	// inherited says the stream was there before this coordinator, so what it
	// holds is a predecessor's state.
	inherited bool

	mu     sync.Mutex
	queue  []stateWrite[T]
	wake   chan struct{}
	closed bool
	done   chan struct{}
}

type stateWrite[T any] struct {
	rec  T
	done chan error
}

// openStateStore declares the compacted stream name and starts its writer.
func openStateStore[T stateRecord](ctx context.Context, client *dsclient.Client, log *slog.Logger, name string, tombstone func(string) T) (*stateStore[T], error) {
	ok, err := flow.StreamExists(ctx, client, name)
	if err != nil {
		return nil, fmt.Errorf("wings: check %s: %w", name, err)
	}
	if !ok {
		cfg := streamConfig()
		cfg.Compact = true
		if err := retryUnanswered(ctx, func() error { return client.CreateStream(ctx, name, cfg) }); err != nil {
			return nil, fmt.Errorf("wings: create %s: %w", name, err)
		}
	}
	s, err := client.OpenStream[T](name,
		dsclient.WithKey(func(r T) []byte { return []byte(r.stateKey()) }),
		dsclient.WithTombstone(func(r T) bool { return r.removed() }))
	if err != nil {
		return nil, fmt.Errorf("wings: open %s: %w", name, err)
	}
	st := &stateStore[T]{
		name: name, stream: s, log: log, tombstone: tombstone, inherited: ok,
		wake: make(chan struct{}, 1), done: make(chan struct{}),
	}
	go st.write()
	return st, nil
}

// put queues rec and returns what its write reports, once it has been tried.
// Safe on a nil store and after close. Never blocks, so it may be called under
// the lock that orders a key's records.
func (st *stateStore[T]) put(rec T) <-chan error {
	done := make(chan error, 1)
	if st == nil {
		done <- nil
		return done
	}
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		done <- nil
		return done
	}
	st.queue = append(st.queue, stateWrite[T]{rec: rec, done: done})
	st.mu.Unlock()
	select {
	case st.wake <- struct{}{}:
	default:
	}
	return done
}

// remove queues key's tombstone.
func (st *stateStore[T]) remove(key string) <-chan error {
	var rec T
	if st != nil {
		rec = st.tombstone(key)
	}
	return st.put(rec)
}

// flush waits until everything queued so far has been tried.
func (st *stateStore[T]) flush() {
	if st != nil {
		<-st.put(*new(T))
	}
}

func (st *stateStore[T]) write() {
	defer close(st.done)
	for {
		st.mu.Lock()
		batch := st.queue
		st.queue = nil
		closed := st.closed
		st.mu.Unlock()
		if len(batch) == 0 {
			if closed {
				return
			}
			<-st.wake
			continue
		}
		var recs []T
		for _, w := range batch {
			if w.rec.stateKey() != "" {
				recs = append(recs, w.rec)
			}
		}
		var err error
		if len(recs) > 0 {
			_, err = patiently(context.Background(), func(err error) bool { return unavailable(err) || belowFloor(err) }, func() ([]int64, error) {
				ctx, cancel := context.WithTimeout(context.Background(), stateAppend)
				defer cancel()
				return st.stream.Append(ctx, recs)
			})
			if err != nil {
				st.log.Error("wings: could not record coordinator state; a coordinator taking over may not see it",
					"stream", st.name, "records", len(recs), "err", err)
			}
		}
		for _, w := range batch {
			w.done <- err
		}
	}
}

// close writes what is queued and stops the writer.
func (st *stateStore[T]) close() {
	if st == nil {
		return
	}
	st.mu.Lock()
	st.closed = true
	st.mu.Unlock()
	select {
	case st.wake <- struct{}{}:
	default:
	}
	<-st.done
}

// latest reads the state: the newest record of every key not removed, in the
// order the keys first appeared.
func (st *stateStore[T]) latest(ctx context.Context) ([]T, error) {
	byKey := map[string]T{}
	listed := map[string]bool{}
	var order []string
	for from := int64(0); ; {
		recs, err := patiently(ctx, unavailable, func() ([]dsclient.OffsetRecord[T], error) { return st.stream.Read(ctx, from, 512) })
		if err != nil {
			return nil, fmt.Errorf("wings: read %s at %d: %w", st.name, from, err)
		}
		if len(recs) == 0 {
			break
		}
		for _, r := range recs {
			from = r.Offset + 1
			key := r.Record.stateKey()
			if key == "" {
				continue
			}
			if r.Record.removed() {
				delete(byKey, key)
				continue
			}
			if !listed[key] {
				listed[key] = true
				order = append(order, key)
			}
			byKey[key] = r.Record
		}
	}
	var out []T
	for _, key := range order {
		if r, ok := byKey[key]; ok {
			out = append(out, r)
		}
	}
	return out, nil
}
