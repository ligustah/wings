package flow_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ligustah/wings/flow"
)

// THE POINT: a body that answers every failed thread with a new one, as a pool
// of workers does, takes none of them as failed when its attempt is stopped. The
// next attempt goes on with the threads it had, rather than through a history of
// replacements.
func TestAStoppedSelectLoopResumesWithTheThreadsItHad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const width, total = 4, 12
		store := flow.NewMemStore()
		name := flow.NewName()
		var mu sync.Mutex
		started := map[int]int{}
		failed := 0
		body := func(ctx flow.Context) error {
			var running []*flow.Future[int]
			next, finished := 0, 0
			launch := func() {
				for len(running) < width && next < total {
					id := next
					next++
					running = append(running, ctx.Spawn(func(ctx flow.Context) (int, error) {
						mu.Lock()
						started[id]++
						mu.Unlock()
						select {
						case <-time.After(time.Duration(10+id) * time.Second):
							return id, nil
						case <-ctx.Done():
							return 0, ctx.Err()
						}
					}))
				}
			}
			launch()
			for len(running) > 0 {
				sel := ctx.Select()
				for i, f := range running {
					sel.Await(f, func(_ int, err error) error {
						running = append(running[:i:i], running[i+1:]...)
						if err != nil {
							failed++
						} else {
							finished++
						}
						// Busy when the stop comes, so the threads are over by the
						// time the loop looks again.
						if _, err := ctx.Effect(func() (int, error) { time.Sleep(20 * time.Second); return 0, nil }); err != nil {
							return err
						}
						launch()
						return nil
					})
				}
				if err := sel.Do(ctx); err != nil {
					return err
				}
			}
			if finished != total {
				return errors.New("threads were lost")
			}
			return nil
		}

		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		defer cancel()
		if err := flow.Run(ctx, name, body, flow.WithStore(store), flow.Once()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the stopped attempt ended with %v", err)
		}
		if failed != 0 {
			t.Fatalf("the body was told %d threads failed; the attempt was stopped", failed)
		}
		mu.Lock()
		before := len(started)
		mu.Unlock()
		if before == total {
			t.Fatalf("all %d threads were started by the time of the stop; a stop launches none", total)
		}
		if err := flow.Run(t.Context(), name, body, flow.WithStore(store), flow.Once()); err != nil {
			t.Fatalf("the next attempt: %v", err)
		}
		if failed != 0 {
			t.Fatalf("the next attempt saw %d threads fail", failed)
		}
	})
}

// A body that shrugs off a cancelled wait and carries on does nothing more once
// its attempt is over, and has not finished by returning: the next attempt waits
// for what this one gave up on.
func TestABodyThatIgnoresBeingStoppedHasNotFinished(t *testing.T) {
	store := flow.NewMemStore()
	name := flow.NewName()
	release := make(chan struct{})
	var effects atomic.Int32
	var got int
	body := func(ctx flow.Context) error {
		v, err := ctx.Spawn(func(ctx flow.Context) (int, error) {
			select {
			case <-release:
				return 7, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}).Await(ctx)
		if err != nil {
			v = -1
		}
		ctx.Logger().Info("waited", "got", v)
		_, _ = ctx.Effect(func() (int, error) { effects.Add(1); got = v; return v, nil })
		return nil
	}

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := flow.Run(ctx, name, body, flow.WithStore(store), flow.Once()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the stopped attempt ended with %v, want it interrupted", err)
	}
	if n := effects.Load(); n != 0 {
		t.Fatalf("%d effects ran after the stop", n)
	}
	close(release)
	if err := flow.Run(t.Context(), name, body, flow.WithStore(store), flow.Once()); err != nil {
		t.Fatalf("the next attempt: %v", err)
	}
	if got != 7 {
		t.Fatalf("the next attempt got %d, want the thread's 7", got)
	}
}
