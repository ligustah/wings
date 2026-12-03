package flow

import (
	"context"
)

// A shared channel's records live on two durable streams named for its id:
// [ChannelValueStream] carries the writer's values and closes,
// [ChannelConsumeStream] the reader's consume reports and its link marker. flow
// says what a channel is; the [Store] moves the records and the engine carries
// the streams between machines. A channel has one reader and one writer: the
// reader drains the value stream in order the way it drains a local channel — the
// pump mirrors the stream into the queue — and a bounded sender frees its buffer
// as the reader's consume reports come back on the other stream.

// ChannelRetirer is an optional [Store] capability: reclaiming the channels a
// thread created during a call that ran elsewhere, once it returns. Only its
// return is in the thread's history, and a replay re-inserts it rather than
// entering the call, so those channels hold nothing a later replay reads. ids are
// the channels' shared ids ("<run>/<name>"). Best-effort and asynchronous.
type ChannelRetirer interface {
	RetireChannels(ctx context.Context, run string, ids []string)
}

// ChannelQuiescer is an optional [Store] capability: letting go of the channels
// a thread created during a call that ran on the thread itself, once the call
// returns, while keeping their data. Such a call's steps are in the thread's own
// history, so a replay enters it again and reads its receives back from these
// channels: the store stops following them, and reclaims them with the run.
type ChannelQuiescer interface {
	QuiesceChannels(ctx context.Context, run string, ids []string)
}

// channelID names a channel of this run to other runs.
func (r *runState) channelID(name string) string { return r.name + "/" + name }

// linkContext is the context the run's channel pumps live on, ended by finish.
func (r *runState) linkContext() context.Context {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.linkCtx == nil {
		r.linkCtx, r.linkStop = context.WithCancel(context.Background())
	}
	return r.linkCtx
}

// encoding serialises the run's encodes, one at a time, so a channel shared in a
// value is named without racing another thread's encode.
func (r *runState) encoding(encode func() ([]byte, error)) ([]byte, error) {
	r.encMu.Lock()
	defer r.encMu.Unlock()
	return encode()
}

// attach connects this run to a channel another run owns, once. mode is the
// handle's role, deciding which of the channel's streams this run's pumps follow.
func (r *runState) attach(ctx context.Context, id string, capacity int, mode handleMode) (*chanState, error) {
	if cs := r.channel(id); cs != nil {
		cs.activate(r.linkContext(), r.store, id, mode)
		return cs, nil
	}
	cs := newChanState(capacity)

	r.mu.Lock()
	if r.channels == nil {
		r.channels = map[string]*chanState{}
	}
	if existing, ok := r.channels[id]; ok {
		r.mu.Unlock()
		existing.activate(r.linkContext(), r.store, id, mode)
		return existing, nil
	}
	r.channels[id] = cs
	r.mu.Unlock()

	cs.activate(r.linkContext(), r.store, id, mode)
	return cs, nil
}

// closeLinks stops the pumps this run's channels run. Called when the attempt is over.
func (r *runState) closeLinks() {
	r.mu.Lock()
	stop := r.linkStop
	r.linkStop, r.linkCtx = nil, nil
	r.mu.Unlock()
	if stop != nil {
		stop()
	}
}

// channelPrefetch bounds how many value-carrying items the reader's pump holds in
// memory at once: it stops pulling from the durable stream once this many are
// buffered and unconsumed, and resumes as the run body consumes them. So a reader
// that falls behind leaves the backlog on the stream (disk, retention-bounded)
// rather than mirroring it all into RAM. Independent of channel capacity, which only
// governs whether the sender parks.
const channelPrefetch = 64

// channelPrefetchBytes bounds the read-ahead's bytes as channelPrefetch bounds its
// count, except that one value is always held: a channel of values larger than
// this holds one at a time.
const channelPrefetchBytes = 4 << 20

// prefetchFull reports whether the read-ahead is at either bound. Only items still
// holding their bytes count — a consumed, claimed, or writer-dropped item has none
// — so the bound tracks resident memory, not queue length.
func (cs *chanState) prefetchFull() bool {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.prefetchFullLocked()
}

func (cs *chanState) prefetchFullLocked() bool {
	held, size := 0, 0
	for _, it := range cs.items {
		if it.data != nil {
			held++
			size += len(it.data)
		}
	}
	return held >= channelPrefetch || (held > 0 && size >= channelPrefetchBytes)
}

// awaitPrefetchRoom blocks until the read-ahead has room, or ctx ends (then it
// returns false). Consuming a value frees room and wakes it.
func (cs *chanState) awaitPrefetchRoom(ctx context.Context) bool {
	for {
		cs.mu.Lock()
		if !cs.prefetchFullLocked() {
			cs.mu.Unlock()
			return true
		}
		wait := cs.changed
		cs.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return false
		}
	}
}

// activate makes a channel stream-backed: it remembers the channel's id and store
// and starts the pumps that follow its streams. mode is the role of the handle
// being attached — reader, writer, or both — deciding which streams it follows: a
// reader follows the value stream (values and closes), a writer of a bounded
// channel follows the consume stream (the reader's reports that free its buffer;
// an unbounded channel's sender never waits on them). A handle that
// may do both follows the value stream only once this run receives (see
// [chanState.follow]): a run that only sends would otherwise read its own values
// back and hold them until it ends. Each pump starts once; a later handle with
// another role starts the one it adds, since the reader and writer of one channel
// can share this run's state in either order.
func (cs *chanState) activate(ctx context.Context, store Store, id string, mode handleMode) {
	cs.mu.Lock()
	if cs.pumpCtx == nil {
		cs.store = store
		cs.id = id
		// A per-channel context under the run's, so retire can stop one channel's
		// pumps without ending the run's others.
		cs.pumpCtx, cs.stop = context.WithCancel(ctx)
	}
	pctx := cs.pumpCtx
	consumes := mode != modeRead && cs.capacity >= 0 && !cs.consumesOn
	cs.consumesOn = cs.consumesOn || consumes
	cs.mu.Unlock()

	if mode == modeRead {
		cs.follow()
	}
	if consumes {
		go cs.pumpConsumes(pctx, cs.store, cs.id)
	}
}

// follow starts the pump that follows the value stream, once. A no-op before
// activate.
func (cs *chanState) follow() {
	cs.mu.Lock()
	start := cs.pumpCtx != nil && !cs.valuesOn
	cs.valuesOn = cs.valuesOn || start
	ctx, store, id := cs.pumpCtx, cs.store, cs.id
	cs.mu.Unlock()
	if start {
		go cs.pumpValues(ctx, store, id)
	}
}

// retire stops the channel's pumps. Called when the call that created the channel
// has returned, so this attempt reads it no more (see
// [threadState.retireCallChannels]).
func (cs *chanState) retire() {
	cs.mu.Lock()
	stop := cs.stop
	cs.stop = nil
	cs.mu.Unlock()
	if stop != nil {
		stop()
	}
}

// pumpValues follows the channel's value stream, mirroring its values into the
// queue in order and shutting the channel on a close. It holds only a bounded
// read-ahead in memory; the durable stream keeps the rest until the reader
// catches up. A full read-ahead stops the follow rather than waiting inside it,
// which would hold the value in hand and the rest of its read besides; the
// follow resumes at that value once there is room. The pump ends at the close,
// which every value precedes, or when its context does.
func (cs *chanState) pumpValues(ctx context.Context, store Store, id string) {
	var from int64
	for cs.awaitPrefetchRoom(ctx) {
		full := false
		_ = store.Follow(ctx, ChannelValueStream(id), from, func(ea EventAt) bool {
			it := ea.Event.GetChannelItem()
			switch {
			case it == nil:
			case it.GetClosed():
				cs.shut()
				return false
			case it.GetLink(), it.GetConsumed():
				// A link marker or a consume report has no value and never joins the
				// channel's record; the value stream should carry neither, but skip them.
			default:
				if cs.prefetchFull() {
					full = true
					return false
				}
				// Fills a placeholder the writer queued by identity, or queues the value
				// for a reader attached to a channel another run writes.
				cs.put(ctx, it.GetFrom(), it.GetSeq(), it.GetData(), true)
			}
			from = ea.Offset + 1
			return true
		})
		if !full {
			return
		}
	}
}

// pumpConsumes follows the channel's consume stream, freeing a bounded sender's
// mirrored place as the reader reports taking each value.
func (cs *chanState) pumpConsumes(ctx context.Context, store Store, id string) {
	_ = store.Follow(ctx, ChannelConsumeStream(id), 0, func(ea EventAt) bool {
		if it := ea.Event.GetChannelItem(); it.GetConsumed() {
			cs.free(it.GetFrom(), it.GetSeq())
		}
		return true
	})
}
