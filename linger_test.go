package wings

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
)

type syncLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *syncLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *syncLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// lingers' first attempt holds an open transaction, goes quiet so it is moved
// and stopped, and returns only after its retry has settled the job, committing
// what it held as it goes.
var lingers = flow.Define(func(ctx flow.Context, _ int) (string, error) {
	if ctx.Attempt() > 0 {
		return "retry", nil
	}
	if _, err := ctx.Effect(func() (int, error) { return 1, nil }); err != nil {
		return "", err
	}
	time.Sleep(6 * time.Second)
	return "first", nil
}, flow.WithName("test.lingers"), flow.WithHeartbeatTimeout(300*time.Millisecond))

var echoAfterLinger = flow.Define(func(ctx flow.Context, v int) (int, error) {
	got, err := ctx.Effect(func() (int, error) { return v, nil })
	return got, err
}, flow.WithName("test.echoAfterLinger"))

// THE POINT: an abandoned attempt that outlives its job — its work ignored the
// stop — does not break the coordinator's copy of its worker when its last
// writes land after the job's streams were reclaimed; later jobs there still
// run.
func TestAnAttemptThatOutlivesItsJobLeavesThePullWhole(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	logs := &syncLog{}
	c := start(t, Config{
		Target: LocalProcess(), Workers: 2, CommitInterval: time.Hour,
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	got, err := lingers(c.Bind(t.Context()), 0)
	if err != nil || got != "retry" {
		t.Fatalf("got (%q, %v), want the retry's answer", got, err)
	}
	time.Sleep(10 * time.Second)
	for i := range 8 {
		v, err := echoAfterLinger(c.Bind(t.Context()), i)
		if err != nil || v != i {
			t.Fatalf("call %d after the linger: (%d, %v)", i, v, err)
		}
	}
	for _, bad := range []string{"cannot be copied whole", "pull of a worker is wedged", "made no progress"} {
		if strings.Contains(logs.String(), bad) {
			t.Fatalf("the coordinator's pull broke (%q):\n%s", bad, logs.String())
		}
	}
}

// writesAfterMove's first attempt goes quiet, is moved, and writes on before
// its stop lands; the retry runs long, beating.
var writesAfterMove = flow.Define(func(ctx flow.Context, _ int) (string, error) {
	if ctx.Attempt() > 0 {
		for i := range 60 {
			if err := ctx.Heartbeat(i); err != nil {
				return "", err
			}
			time.Sleep(200 * time.Millisecond)
		}
		return "retry", nil
	}
	if err := ctx.Heartbeat(0); err != nil {
		return "", err
	}
	time.Sleep(time.Second)
	for i := range 20 {
		if _, err := ctx.Effect(func() (int, error) { return i, nil }); err != nil {
			return "", err
		}
		time.Sleep(100 * time.Millisecond)
	}
	return "first", nil
}, flow.WithName("test.writesAfterMove"), flow.WithHeartbeatTimeout(300*time.Millisecond))

// THE POINT: what a moved attempt writes after the move does not leave its
// worker looking forever behind the coordinator, so the pull watchdog never
// takes a healthy worker for lost while the retry runs elsewhere.
func TestWritesAfterAMoveDoNotWedgeThePull(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	defer func(w, i, f time.Duration) { pullWatchInterval, pullInterruptGrace, pullFaultGrace = w, i, f }(
		pullWatchInterval, pullInterruptGrace, pullFaultGrace)
	pullWatchInterval, pullInterruptGrace, pullFaultGrace = 500*time.Millisecond, 3*time.Second, 6*time.Second

	logs := &syncLog{}
	c := start(t, Config{
		Target: LocalProcess(), Workers: 2,
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	got, err := writesAfterMove(c.Bind(t.Context()), 0)
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	if got != "retry" && got != "first" {
		t.Fatalf("got %q", got)
	}
	for _, bad := range []string{"pull of a worker is wedged", "made no progress"} {
		if strings.Contains(logs.String(), bad) {
			t.Fatalf("the pull watchdog took a healthy worker for stalled (%q)", bad)
		}
	}
}
