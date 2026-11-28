package flow_test

import (
	"context"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

// THE POINT: a select's send case waits for room without missing the reader
// that makes it: a value taken between the select's readiness check and its
// wait still wakes it. Run many times, since the gap is narrow.
func TestASelectSendNeverMissesTheRoomAReaderMakes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	for round := range 300 {
		err := flow.Run(ctx, flow.NewName(), func(ctx flow.Context) error {
			r, w := ctx.NewChannel[int](flow.WithCapacity(1))
			got := ctx.Spawn(func(ctx flow.Context) (int, error) {
				n := 0
				for {
					_, more, err := r.Recv(ctx)
					if err != nil || !more {
						return n, err
					}
					n++
				}
			})
			for i := range 50 {
				if err := ctx.Select().Send(w, i, func(err error) error { return err }).Do(ctx); err != nil {
					return err
				}
			}
			if err := w.Close(ctx); err != nil {
				return err
			}
			n, err := got.Await(ctx)
			if err == nil && n != 50 {
				t.Errorf("round %d: the reader got %d of 50", round, n)
			}
			return err
		}, flow.WithStore(flow.NewMemStore()))
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
	}
}
