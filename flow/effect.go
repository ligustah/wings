package flow

import (
	"errors"
	"fmt"
	"time"

	"github.com/ligustah/durable_streams/dswire"

	"github.com/ligustah/wings/flow/protos"
)

// Effect calls f once and records its result (error included), so a replay
// returns the same outcome without calling f again. Use it for the
// nondeterministic reads a run body needs — the clock, a random number, a
// hostname, a file that may change. f must not use the run's context, and T
// must be round-trippable by the codec.
//
//	host, err := ctx.Effect(os.Hostname)
func (c Context) Effect[T any](f func() (T, error)) (T, error) {
	var zero T
	t := threadFrom(c)
	if t == nil {
		return zero, errors.New("flow: Effect called outside a Run")
	}
	if f == nil {
		return zero, errors.New("flow: Effect requires a non-nil function")
	}
	codec := dswire.ReflectCodec[T]{New: allocator[T]()}

	ev, err := t.expect[*protos.EffectEvent]()
	if err != nil {
		return zero, err
	}
	if ev != nil {
		payload, err := unpackResult(ev.GetResult())
		if err != nil {
			return zero, err
		}
		out, err := dswire.DecodeRecord(codec, payload)
		if err != nil {
			return zero, fmt.Errorf("flow: decode recorded effect: %w", err)
		}
		return out, nil
	}

	out, ferr := flushingPast(c, t, f)
	var payload []byte
	if ferr == nil {
		payload, err = dswire.EncodeRecord(codec, out)
		if err != nil {
			return zero, fmt.Errorf("flow: encode effect result: %w", err)
		}
	}
	t.record(&protos.EffectEvent{Result: packResult(payload, ferr)})
	if err := t.err(); err != nil {
		return zero, err
	}
	return out, ferr
}

// flushingPast calls f, committing t's open transaction if f outlasts the
// blocking beat, so the backend does not reap it under a slow f while a quick
// one costs no commit. Once is enough: f writes nothing, so none opens after.
func flushingPast[T any](c Context, t *threadState, f func() (T, error)) (T, error) {
	flushed := make(chan struct{})
	timer := time.AfterFunc(t.run.opts.blockingBeat, func() {
		defer close(flushed)
		_ = t.commitBoundary(c)
	})
	// A commit still under way must end before the thread writes again, or it
	// could part a channel value from its send event.
	defer func() {
		if !timer.Stop() {
			<-flushed
		}
	}()
	return f()
}
