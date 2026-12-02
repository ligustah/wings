package wings

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// A moved receiver landing on a worker that already reads its channel needs no
// catch-up of its own: the push running there carries the values, and a second
// mirror on the push's group would fence its commits.
func TestACatchUpLeavesARunningPushAlone(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	logs := &syncLog{}
	c := start(t, Config{
		Target: LocalProcess(), Workers: 1,
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	shared, err := c.sharedClient()
	if err != nil {
		t.Fatal(err)
	}
	const id = "test/run.ch1"
	values := chanValues(id)
	if err := ensureStream(t.Context(), shared, values); err != nil {
		t.Fatal(err)
	}
	src, err := shared.OpenStream[string](values)
	if err != nil {
		t.Fatal(err)
	}
	w := firstWorker(t, c)
	c.subscribeChannel(w.id, id)

	const sent = 400
	appended := make(chan error, 1)
	go func() {
		for i := range sent {
			if _, err := src.Append(t.Context(), []string{fmt.Sprintf("v%d", i)}); err != nil {
				appended <- err
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		appended <- nil
	}()
	time.Sleep(200 * time.Millisecond)
	for range 3 {
		if err := c.prePushChannel(t.Context(), shared, w, id); err != nil {
			t.Fatalf("catching up a channel already pushed: %v", err)
		}
	}
	if err := <-appended; err != nil {
		t.Fatal(err)
	}

	dst, err := w.client.OpenStream[string](values)
	if err != nil {
		t.Fatal(err)
	}
	count := func() int {
		n := 0
		for from := int64(0); ; {
			recs, err := dst.Read(t.Context(), from, 256)
			if err != nil || len(recs) == 0 {
				return n
			}
			n += len(recs)
			from = recs[len(recs)-1].Offset + 1
		}
	}
	if !eventually(t, 30*time.Second, func() bool { return count() >= sent }) {
		t.Fatalf("the worker holds %d of the %d values sent; the push stopped", count(), sent)
	}
	if strings.Contains(logs.String(), "stopped pushing a shared channel") {
		t.Fatalf("the running push was knocked over:\n%s", logs)
	}
}
