package flow

// Merge fans several channels in: it returns a channel that carries every value
// received on ins, in the order they arrive, and closes once all of ins have
// closed. A thread of its own does the forwarding, so it becomes the reader of
// every one of ins and the writer of the result. The future finishes when that
// thread does; await it to learn whether every value was forwarded, since a
// failure also leaves the result unclosed. opts shape the result channel.
//
//	all, merged := flow.Merge(ctx, []flow.Reader[int]{left, right})
//	v, more, err := all.Recv(ctx) // ... until more is false
//	_, err = merged.Await(ctx)
func Merge[T any](ctx Context, ins []Reader[T], opts ...ChannelOption) (Reader[T], *Future[None]) {
	r, w := ctx.NewChannel[T](opts...)
	done := ctx.Spawn(func(ctx Context) (None, error) {
		open := append([]Reader[T](nil), ins...)
		start := 0
		for len(open) > 0 {
			sel := ctx.Select()
			var got T
			took, shut := -1, -1
			// Rotated each round so a busy input cannot starve the others: ties go
			// to the case added first.
			for k := range open {
				i := (start + k) % len(open)
				sel.Recv(open[i], func(v T, more bool, err error) error {
					if err != nil {
						return err
					}
					if more {
						got, took = v, i
					} else {
						shut = i
					}
					return nil
				})
			}
			if err := sel.Do(ctx); err != nil {
				return None{}, err
			}
			if shut >= 0 {
				open = append(open[:shut], open[shut+1:]...)
				start = shut
				continue
			}
			if err := w.Send(ctx, got); err != nil {
				return None{}, err
			}
			start = took + 1
		}
		return None{}, w.Close(ctx)
	})
	return r, done
}

// Distribute fans a channel out across n channels: each value received on in
// goes to whichever of the results can take it first, so a slow reader gets
// fewer, and all of them close once in has. A thread of its own does the
// forwarding, so it becomes the reader of in and the writer of every result.
// Await the future to learn whether every value was handed on. opts shape the
// result channels, which hold one value each unless opts give a capacity; a
// larger one hands values out further ahead of the readers, and so less evenly.
//
//	outs, spread := flow.Distribute(ctx, work, 4)
//	for _, out := range outs {
//		ctx.Go(Consume, Feed{Values: out})
//	}
func Distribute[T any](ctx Context, in Reader[T], n int, opts ...ChannelOption) ([]Reader[T], *Future[None]) {
	rs, ws := make([]Reader[T], n), make([]Writer[T], n)
	for i := range n {
		rs[i], ws[i] = ctx.NewChannel[T](append([]ChannelOption{WithCapacity(1)}, opts...)...)
	}
	done := ctx.Spawn(func(ctx Context) (None, error) {
		start := 0
		for {
			v, more, err := in.Recv(ctx)
			if err != nil {
				return None{}, err
			}
			if !more {
				break
			}
			if n == 0 {
				continue
			}
			sel := ctx.Select()
			sent := -1
			for k := range n {
				i := (start + k) % n
				sel.Send(ws[i], v, func(err error) error {
					sent = i
					return err
				})
			}
			if err := sel.Do(ctx); err != nil {
				return None{}, err
			}
			start = sent + 1
		}
		for _, w := range ws {
			if err := w.Close(ctx); err != nil {
				return None{}, err
			}
		}
		return None{}, nil
	})
	return rs, done
}
