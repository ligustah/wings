package wings

import (
	"context"
	"testing"
	"time"
)

// THE POINT: what a coordinator decided about a worker — that it is being
// emptied, how long it took to boot — survives the coordinator, so the next one
// does not hand an emptied worker new work and keep paying for it. A worker
// that leaves takes its record with it.
func TestATakenOverWorkerKeepsWhatWasDecidedAboutIt(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	cloud := newFakeCloud(t)
	dir := t.TempDir()
	first := startRemote(t, dir, cloud, 2)
	first.mu.Lock()
	emptied, kept := first.workers[0], first.workers[1]
	emptied.vacating = true
	first.noteWorkerLocked(emptied)
	boot := emptied.boot
	first.mu.Unlock()
	first.workerStates.flush()
	abandon(t, first)

	second := startRemote(t, dir, cloud, 2)
	second.mu.Lock()
	var gotEmptied, gotKept *workerConn
	for _, w := range second.workers {
		switch w.id {
		case emptied.id:
			gotEmptied = w
		case kept.id:
			gotKept = w
		}
	}
	bootTime := second.bootTime
	second.mu.Unlock()
	if gotEmptied == nil || gotKept == nil {
		t.Fatal("the restarted coordinator did not take both workers over")
	}
	if !gotEmptied.vacating || gotKept.vacating {
		t.Fatalf("emptying: %v and %v; want only the worker being emptied", gotEmptied.vacating, gotKept.vacating)
	}
	if boot <= 0 || gotEmptied.boot != boot || bootTime < boot {
		t.Fatalf("boot %s, recovered %s, cluster's %s; want the measured boot kept", boot, gotEmptied.boot, bootTime)
	}

	if err := second.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	third, err := Start(t.Context(), Config{Dir: dir, ReconnectTimeout: time.Second})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer third.Stop(context.Background())
	left, err := third.workerStates.latest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range left {
		if r.ID == emptied.id || r.ID == kept.id {
			t.Fatalf("worker %s still recorded after a stop released it", r.ID)
		}
	}
}
