package wings

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ligustah/durable_streams/dsclient"

	"github.com/ligustah/wings/flow"
)

// movesOnce's first attempt commits some history, leaves its process id at
// marker, and goes quiet until it is moved and stopped; the retry answers.
var movesOnce = flow.Define(func(ctx flow.Context, marker string) (string, error) {
	if ctx.Attempt() > 0 {
		return "retry", nil
	}
	if _, err := ctx.Effect(func() (int, error) { return 1, nil }); err != nil {
		return "", err
	}
	if err := ctx.Heartbeat(0); err != nil {
		return "", err
	}
	if err := os.WriteFile(marker, []byte(strconv.Itoa(os.Getpid())), 0o644); err != nil {
		return "", err
	}
	<-ctx.Done()
	return "", ctx.Err()
}, flow.WithName("test.movesOnce"), flow.WithHeartbeatTimeout(300*time.Millisecond))

// THE POINT: a settled job's moved-away attempt is reclaimed only once its
// worker's writes are home. Reclaimed before, the reclaim either deletes a stream
// a pull is still copying, which wedges that worker's whole pull, or misses one
// not yet copied, which then lands on the coordinator for good.
func TestAMovedAttemptIsReclaimedOnlyOnceItsWritesAreHome(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	var held atomic.Value
	held.Store("*")
	pullHold = func(ctx context.Context, worker string) error {
		for {
			if h := held.Load().(string); h != "*" && h != worker {
				return nil
			}
			if err := pause(ctx, 50*time.Millisecond); err != nil {
				return err
			}
		}
	}
	t.Cleanup(func() { pullHold = nil })

	c := start(t, Config{Target: LocalProcess(), Workers: 2, Concurrency: 1})
	marker := filepath.Join(t.TempDir(), "pid")

	type outcome struct {
		got string
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		got, err := movesOnce(c.Bind(t.Context()), marker)
		done <- outcome{got, err}
	}()

	var pid int
	deadline := time.Now().Add(60 * time.Second)
	for pid == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the first attempt never ran")
		}
		if b, err := os.ReadFile(marker); err == nil {
			pid, _ = strconv.Atoi(string(b))
		}
		time.Sleep(50 * time.Millisecond)
	}
	var first *workerConn
	c.mu.Lock()
	for _, w := range c.workers {
		if w.proc != nil && w.proc.Pid == pid {
			first = w
		}
	}
	c.mu.Unlock()
	if first == nil {
		t.Fatalf("no worker runs as pid %d", pid)
	}
	held.Store(first.id)

	select {
	case res := <-done:
		if res.err != nil || res.got != "retry" {
			t.Fatalf("got (%q, %v), want the retry's answer", res.got, res.err)
		}
	case <-time.After(90 * time.Second):
		t.Fatal("the retry never settled the job")
	}
	entries := awaitJournal(t, c, func(es []journalEntry) bool {
		for _, e := range es {
			if e.Func == "test.movesOnce" && e.Kind == journalCompleted {
				return true
			}
		}
		return false
	})
	var job string
	for _, e := range entries {
		if e.Func == "test.movesOnce" && e.Kind == journalCompleted {
			job = e.Job
		}
	}
	if job == "" {
		t.Fatal("the job's completion was never journaled")
	}
	held.Store("")

	shared, err := c.sharedClient()
	if err != nil {
		t.Fatal(err)
	}
	firstHistory := func(ctx context.Context, client *dsclient.Client) []string {
		names, err := client.ListStreams(ctx)
		if err != nil {
			return []string{"(could not list: " + err.Error() + ")"}
		}
		var out []string
		for _, name := range names {
			if o, ok := parseOutput(name); ok && o.Prefix == historyPrefix && o.Job == streamPart(job) && o.Attempt == 0 {
				out = append(out, name)
			}
		}
		return out
	}
	var left []string
	deadline = time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(500 * time.Millisecond)
		left = append(firstHistory(t.Context(), shared), firstHistory(t.Context(), first.client)...)
		if len(left) == 0 {
			return
		}
	}
	t.Fatalf("the moved attempt's history outlived the job: %v", left)
}

type sendAndMark struct {
	Values flow.Writer[int] `json:"values"`
	Marker string           `json:"marker"`
}

// sendsThenMarks sends one value, then leaves its process id where the test can
// find it.
var sendsThenMarks = flow.Define(func(ctx flow.Context, in sendAndMark) (int, error) {
	if err := in.Values.Send(ctx, 7); err != nil {
		return 0, err
	}
	if _, err := ctx.Effect(func() (int, error) {
		return 0, os.WriteFile(in.Marker, []byte(strconv.Itoa(os.Getpid())), 0o644)
	}); err != nil {
		return 0, err
	}
	return os.Getpid(), nil
}, flow.WithName("test.sendsThenMarks"))

// THE POINT: a job whose result is in but whose sends are still only on its
// worker is not settled, so when that worker dies the job runs again and the
// value still reaches its reader. Settled early, it would never run again, and
// the reader would wait forever for a value that died with the worker.
func TestAJobIsNotSettledBeforeItsSendsAreHome(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	release := make(chan struct{})
	pullHold = func(ctx context.Context, _ string) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	t.Cleanup(func() { pullHold = nil })

	c := start(t, Config{Target: LocalProcess(), Workers: 2, Concurrency: 1})
	marker := filepath.Join(t.TempDir(), "pid")

	done := make(chan error, 1)
	var got int
	go func() {
		done <- c.Run(t.Context(), flow.NewName(), func(ctx flow.Context) error {
			r, w := ctx.NewChannel[int]()
			f := ctx.Go(sendsThenMarks, sendAndMark{Values: w, Marker: marker})
			v, _, err := r.Recv(ctx)
			if err != nil {
				return err
			}
			got = v
			_, err = f.Await(ctx)
			return err
		})
	}()

	var pid int
	deadline := time.Now().Add(60 * time.Second)
	for pid == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the job never ran")
		}
		if b, err := os.ReadFile(marker); err == nil {
			pid, _ = strconv.Atoi(string(b))
		}
		time.Sleep(50 * time.Millisecond)
	}
	// Long enough for the result to reach the coordinator.
	time.Sleep(2 * time.Second)

	var victim *workerConn
	c.mu.Lock()
	for _, w := range c.workers {
		if w.proc != nil && w.proc.Pid == pid {
			victim = w
		}
	}
	c.mu.Unlock()
	if victim == nil {
		t.Fatalf("no worker runs as pid %d", pid)
	}
	if err := victim.proc.Kill(); err != nil {
		t.Fatalf("kill worker: %v", err)
	}
	close(release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(90 * time.Second):
		t.Fatal("the reader never got the value: the job settled with its send still only on the worker that died")
	}
	if got != 7 {
		t.Fatalf("got %d, want 7", got)
	}
}
