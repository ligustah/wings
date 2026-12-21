package wings

import (
	"slices"
	"testing"
	"time"

	"github.com/ligustah/durable_streams/broker/embed"
	"github.com/ligustah/durable_streams/dsclient"

	"github.com/ligustah/wings/flow"
)

// THE POINT: a job's history is dropped when it returns, mid-run, not only when the
// whole run ends — so a long run of short activities does not accumulate their
// histories. fanSum and the threads it forks record events, so they leave history
// streams; those are gone while the run is still held open on other work.
func TestASettledJobsHistoryIsDropped(t *testing.T) {
	c := start(t, Config{Target: InProcess(), Workers: 2, Concurrency: 4})

	hold := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
			if _, err := ctx.Go(fanSum, struct{}{}).Await(ctx); err != nil {
				return err
			}
			// Hold the run open in-process (no job of its own), so fanSum's histories
			// are the only ones and they should be reclaimed while this waits — proof
			// the drop is per-activity, not only per-run.
			_, err := ctx.Blocking(func() (struct{}, error) {
				<-hold
				return struct{}{}, nil
			})
			return err
		})
	}()

	deadline := time.Now().Add(30 * time.Second)
	dropped := false
	for time.Now().Before(deadline) {
		if streamsWithPrefix(t, c, historyPrefix) == 0 {
			dropped = true
			break
		}
		select {
		case err := <-done:
			close(hold)
			t.Fatalf("run finished before its history was seen dropped mid-run: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
	close(hold)
	if !dropped {
		t.Fatal("the settled job's history streams were not dropped while the run was still open")
	}
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// THE POINT: RetainHistory keeps a returned job's history — the anchor that proves
// the history above is real and normally created, and that the flag turns the drop
// off so a finished thread tree stays inspectable.
func TestRetainHistoryKeepsAReturnedJobsHistory(t *testing.T) {
	c := start(t, Config{Target: InProcess(), Workers: 2, Concurrency: 4, RetainHistory: true})

	var got int
	err := c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
		var err error
		got, err = ctx.Go(fanSum, struct{}{}).Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got != 15 {
		t.Fatalf("fanSum returned %d, want 15", got)
	}
	if streamsWithPrefix(t, c, historyPrefix) == 0 {
		t.Fatal("RetainHistory was set but the returned job's history was dropped anyway")
	}
}

// THE POINT: history followers share one listing of the store, re-listed only
// once it is historyRelist old, and each finds only its own job attempt's
// streams in it.
func TestHistoryFollowersShareOneListing(t *testing.T) {
	defer func(d time.Duration) { historyRelist = d }(historyRelist)
	historyRelist = 300 * time.Millisecond

	b, err := embed.StartInProcess(embed.InProcessConfig{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	client := dsclient.Wrap(b.Client())
	ctx := t.Context()
	create := func(job string, attempt int, thread string) {
		t.Helper()
		if err := ensureStream(ctx, client, historyName(job, attempt, thread)); err != nil {
			t.Fatal(err)
		}
	}
	create("j1", 1, "a")
	create("j1", 1, "a.b")
	create("j1", 2, "a")
	create("j2", 1, "a")

	var x historyIndex
	of := func(job string, attempt int) []string {
		t.Helper()
		names, err := x.of(ctx, client, job, attempt)
		if err != nil {
			t.Fatal(err)
		}
		return names
	}
	want := []string{historyName("j1", 1, "a"), historyName("j1", 1, "a.b")}
	if got := of("j1", 1); !slices.Equal(got, want) {
		t.Fatalf("j1 attempt 1 has %v, want %v", got, want)
	}
	if got := of("j2", 1); len(got) != 1 {
		t.Fatalf("j2 attempt 1 has %v, want one stream", got)
	}

	create("j1", 1, "a.c")
	if got := of("j1", 1); len(got) != 2 {
		t.Fatalf("a fresh listing was taken: j1 attempt 1 has %v", got)
	}
	time.Sleep(historyRelist)
	if got := of("j1", 1); len(got) != 3 {
		t.Fatalf("a stale listing was kept: j1 attempt 1 has %v", got)
	}
}
