package wings

import (
	"context"
	"log/slog"
	"testing"
	"time"
)

// THE POINT: a broker is in contact while any call is in flight, however long
// ago it began, and quiet only from when the last call ended.
func TestContactIsQuietOnlyOnceNoCallIsInFlight(t *testing.T) {
	t0 := time.Now()
	w := newContactWatch(t0)
	w.begin()
	if q := w.quietFor(t0.Add(time.Hour)); q != 0 {
		t.Fatalf("quiet %s with a call in flight, want 0", q)
	}
	w.end(t0.Add(time.Hour))
	if q := w.quietFor(t0.Add(time.Hour + time.Minute)); q != time.Minute {
		t.Fatalf("quiet %s a minute after the last call ended, want 1m", q)
	}
}

// THE POINT: an abandoned broker stops its machine once, after the timeout; one
// with a call open is never stopped.
func TestWatchOrphanStopsOnlyAQuietBroker(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	held := newContactWatch(time.Now())
	held.begin()
	stopped := make(chan struct{}, 2)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	watchOrphan(ctx, held, 50*time.Millisecond, 10*time.Millisecond, log, func() { stopped <- struct{}{} })
	if len(stopped) != 0 {
		t.Fatal("stopped a machine whose coordinator holds a call open")
	}

	quiet := newContactWatch(time.Now())
	done := make(chan struct{})
	go func() {
		watchOrphan(t.Context(), quiet, 50*time.Millisecond, 10*time.Millisecond, log, func() { stopped <- struct{}{} })
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a quiet broker never stopped its machine")
	}
	if len(stopped) != 1 {
		t.Fatalf("stopped %d times, want once", len(stopped))
	}
}

// THE POINT: a cloud worker whose coordinator is alive stays up however long it
// idles, and one whose coordinator is gone ends itself, so a crashed run's
// machines stop billing. Seen for real: a VM left running four hours after its
// coordinator died.
func TestAWorkerWhoseCoordinatorIsGoneStopsItself(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	old := orphanAfter
	orphanAfter = 2 * time.Second
	t.Cleanup(func() { orphanAfter = old })

	cloud := newFakeCloud(t)
	c := startRemote(t, t.TempDir(), cloud, 1)
	cloud.mu.Lock()
	var m *fakeMachine
	for _, fm := range cloud.live {
		m = fm
	}
	cloud.mu.Unlock()

	select {
	case <-m.exited:
		t.Fatal("the worker stopped while its coordinator was alive and it was only idle")
	case <-time.After(3 * orphanAfter):
	}

	abandon(t, c)
	for _, w := range c.workers {
		_ = w.client.Close()
	}
	select {
	case <-m.exited:
	case <-time.After(30 * time.Second):
		t.Fatal("the worker kept running with its coordinator gone")
	}
}
