package wings

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

var sendsSeven = flow.Define(func(ctx flow.Context, out flow.Writer[int]) (flow.None, error) {
	return flow.None{}, out.Send(ctx, 7)
}, flow.WithName("test.sendsSeven"))

// receivesInACall creates a channel, has a forked thread send on it and takes
// the value, all inside the call.
var receivesInACall = flow.Define(func(ctx flow.Context, _ int) (int, error) {
	r, w := ctx.NewChannel[int]()
	f := ctx.Go(sendsSeven, w)
	v, _, err := r.Recv(ctx)
	if err != nil {
		return 0, err
	}
	if _, err := f.Await(ctx); err != nil {
		return 0, err
	}
	return v, nil
}, flow.WithName("test.receivesInACall"))

var callReturned atomic.Bool

var callsThenSleeps = flow.Define(func(ctx flow.Context, sleep time.Duration) (int, error) {
	v, err := receivesInACall(ctx, 0)
	if err != nil {
		return 0, err
	}
	callReturned.Store(true)
	if err := ctx.Sleep(sleep); err != nil {
		return 0, err
	}
	return v, nil
}, flow.WithName("test.callsThenSleeps"))

var _ = flow.Main(callsThenSleeps)

// THE POINT: a call that ran inline has its steps in the caller's history, so a
// resumed run enters it again and its receives read their values back. Those
// values must outlive the call's return until the run is over, or the resume
// waits forever on a value that is gone.
func TestAResumedRunReplaysACallThatReceived(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Target: InProcess(), Workers: 1, Dir: dir}
	callReturned.Store(false)

	first, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	firstCtx, stopFirst := context.WithCancel(t.Context())
	firstDone := make(chan error, 1)
	go func() { firstDone <- first.RunWorkflow(firstCtx, callsThenSleeps, 3*time.Second) }()
	if !eventually(t, 30*time.Second, callReturned.Load) {
		t.Fatal("the call never returned")
	}
	// Long enough for a reclaim started at the return to have landed.
	time.Sleep(time.Second)
	abandon(t, first)
	stopFirst()
	<-firstDone

	second, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer func() {
		if err := second.Stop(context.Background()); err != nil {
			t.Errorf("Stop: %v", err)
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	if err := second.RunWorkflow(ctx, callsThenSleeps, 3*time.Second); err != nil {
		t.Fatalf("the resumed run: %v", err)
	}

	shared, err := second.sharedClient()
	if err != nil {
		t.Fatal(err)
	}
	var left []string
	if !eventually(t, 15*time.Second, func() bool {
		names, err := shared.ListStreams(t.Context())
		if err != nil {
			return false
		}
		left = left[:0]
		for _, n := range names {
			if o, ok := parseOutput(n); ok && (o.Prefix == chanvalPrefix || o.Prefix == chanconsPrefix) {
				left = append(left, n)
			}
		}
		return len(left) == 0
	}) {
		t.Fatalf("the finished run's channels were never reclaimed: %v", left)
	}
}
