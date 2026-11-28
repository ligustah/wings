package flow_test

import (
	"slices"
	"testing"

	"github.com/ligustah/wings/flow"
)

// THE POINT: Merge hands on every value from every input and closes only once
// all of them have.
func TestMergeForwardsEveryInputThenCloses(t *testing.T) {
	var got []int
	err := flow.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		var ins []flow.Reader[int]
		for p := range 3 {
			r, w := ctx.NewChannel[int]()
			ins = append(ins, r)
			ctx.Spawn(func(ctx flow.Context) (flow.None, error) {
				for i := range 5 {
					if err := w.Send(ctx, p*10+i); err != nil {
						return flow.None{}, err
					}
				}
				return flow.None{}, w.Close(ctx)
			})
		}
		all, merged := flow.Merge(ctx, ins)
		for {
			v, more, err := all.Recv(ctx)
			if err != nil {
				return err
			}
			if !more {
				break
			}
			got = append(got, v)
		}
		_, err := merged.Await(ctx)
		return err
	}, flow.WithStore(flow.NewMemStore()))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	slices.Sort(got)
	want := []int{0, 1, 2, 3, 4, 10, 11, 12, 13, 14, 20, 21, 22, 23, 24}
	if !slices.Equal(got, want) {
		t.Fatalf("merged %v, want %v", got, want)
	}
}

// THE POINT: Distribute gives each value to exactly one reader, spreads them
// across readers, and closes every output once its input has.
func TestDistributeSpreadsEachValueOnce(t *testing.T) {
	const n, readers = 40, 4
	var counts []int
	sum := 0
	err := flow.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		in, w := ctx.NewChannel[int]()
		ctx.Spawn(func(ctx flow.Context) (flow.None, error) {
			for i := range n {
				if err := w.Send(ctx, i+1); err != nil {
					return flow.None{}, err
				}
			}
			return flow.None{}, w.Close(ctx)
		})
		outs, spread := flow.Distribute(ctx, in, readers)
		var futs []*flow.Future[[2]int]
		for _, out := range outs {
			futs = append(futs, ctx.Spawn(func(ctx flow.Context) ([2]int, error) {
				var c [2]int
				for {
					v, more, err := out.Recv(ctx)
					if err != nil || !more {
						return c, err
					}
					c[0]++
					c[1] += v
				}
			}))
		}
		for _, f := range futs {
			c, err := f.Await(ctx)
			if err != nil {
				return err
			}
			counts = append(counts, c[0])
			sum += c[1]
		}
		_, err := spread.Await(ctx)
		return err
	}, flow.WithStore(flow.NewMemStore()))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	total := 0
	for _, c := range counts {
		total += c
	}
	if total != n || sum != n*(n+1)/2 {
		t.Fatalf("readers took %d values summing %d, want %d summing %d", total, sum, n, n*(n+1)/2)
	}
	for i, c := range counts {
		if c == 0 {
			t.Errorf("reader %d got nothing of %d values (counts %v)", i, n, counts)
		}
	}
}
