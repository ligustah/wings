package wings

import (
	"bytes"
	stdlog "log"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ligustah/wings/flow"
	"github.com/ligustah/wings/flow/protos"
)

// THE POINT: ctx.Logger() on the coordinator writes durable lines to the thread's
// own log stream — apart from history, through the thread's transaction — so the
// lines are there to read back after the run.
func TestCoordinatorLoggerWritesADurableLog(t *testing.T) {
	c := start(t, Config{Target: InProcess()})
	name := flow.NewName()

	err := c.Run(t.Context(), name, func(ctx flow.Context) error {
		log := ctx.Logger()
		log.Info("first", "n", 1)
		log.Warn("second")
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	client, err := c.sharedClient()
	if err != nil {
		t.Fatalf("shared client: %v", err)
	}
	st, err := eventStream[*protos.LogRecord](client, logStreamName(name, "main"))
	if err != nil {
		t.Fatalf("open log: %v", err)
	}
	recs, err := st.Read(t.Context(), 0, 16)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("the log holds %d lines, want 2", len(recs))
	}
	if recs[0].Record.GetMessage() != "first" || slog.Level(recs[0].Record.GetLevel()) != slog.LevelInfo {
		t.Fatalf("line 0 = %+v, want an Info \"first\"", recs[0].Record)
	}
	if recs[1].Record.GetMessage() != "second" || slog.Level(recs[1].Record.GetLevel()) != slog.LevelWarn {
		t.Fatalf("line 1 = %+v, want a Warn \"second\"", recs[1].Record)
	}
}

// THE POINT: a forked thread's history is dropped once it is joined, but its log
// outlives it — the log stream is not a parseOutput stream, so the drop leaves it.
// Run under a CommitInterval too, so the line and its marker are shown to coalesce
// and still land.
func TestAForkedThreadsLogSurvivesItsHistoryDrop(t *testing.T) {
	c := start(t, Config{Target: InProcess(), CommitInterval: 500 * time.Millisecond})
	name := flow.NewName()

	err := c.Run(t.Context(), name, func(ctx flow.Context) error {
		_, err := ctx.Spawn(func(ctx flow.Context) (int, error) {
			ctx.Logger().Info("from the child")
			return 7, nil
		}).Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	client, err := c.sharedClient()
	if err != nil {
		t.Fatalf("shared client: %v", err)
	}

	// The join drops the child's history; give the drop a moment to land.
	hist := flow.ThreadStream(name, "main.0")
	dropped := false
	for range 50 {
		ok, err := client.StreamExists(t.Context(), hist)
		if err != nil {
			t.Fatalf("check history: %v", err)
		}
		if !ok {
			dropped = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !dropped {
		t.Fatalf("the joined child's history %s was never dropped", hist)
	}

	// Its log is still here, with the line.
	st, err := eventStream[*protos.LogRecord](client, logStreamName(name, "main.0"))
	if err != nil {
		t.Fatalf("open child log: %v", err)
	}
	recs, err := st.Read(t.Context(), 0, 8)
	if err != nil {
		t.Fatalf("read child log: %v", err)
	}
	if len(recs) != 1 || recs[0].Record.GetMessage() != "from the child" {
		t.Fatalf("child log = %+v, want one \"from the child\" line", recs)
	}
}

// THE POINT: a line logged from inside a run's Blocking step (off-thread work) is
// written to the run's durable log like any other — buffered off-thread and flushed
// through the coordinator host with the step's result.
func TestABlockingStepsLogIsDurable(t *testing.T) {
	c := start(t, Config{Target: InProcess()})
	name := flow.NewName()

	err := c.Run(t.Context(), name, func(ctx flow.Context) error {
		log := ctx.Logger()
		_, err := ctx.Blocking(func() (int, error) {
			log.Info("crunching off-thread", "n", 3)
			return 3, nil
		})
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	lines, err := c.RunLogs(t.Context(), name)
	if err != nil {
		t.Fatalf("RunLogs: %v", err)
	}
	found := false
	for _, l := range lines {
		if l.Message == "crunching off-thread" {
			found = true
		}
	}
	if !found {
		t.Fatalf("the blocking step's log line was not durable: %+v", lines)
	}
}

// logsOnWorker logs a line, so a test can fork it onto a worker and check the line
// is pulled home to the coordinator.
var logsOnWorker = flow.Define(func(ctx flow.Context, _ int) (int, error) {
	ctx.Logger().Info("hello from a worker")
	return 1, nil
}, flow.WithName("test.logsOnWorker"))

var _ = flow.Main(logsOnWorker)

// THE POINT: a thread that logs on a worker has its log pulled home, so a run's
// logs are complete on the coordinator wherever its threads ran.
func TestAWorkersLogIsPulledToTheCoordinator(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child processes")
	}
	c := start(t, Config{Target: LocalProcess(), Workers: 1, Concurrency: 1})
	name := flow.NewName()

	err := c.Run(t.Context(), name, func(ctx flow.Context) error {
		_, err := ctx.Go(logsOnWorker, 0).Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	// The child ran on a worker; its log is pulled home asynchronously.
	found := func() bool {
		lines, err := c.RunLogs(t.Context(), name)
		if err != nil {
			t.Fatalf("RunLogs: %v", err)
		}
		for _, l := range lines {
			if l.Message == "hello from a worker" {
				return true
			}
		}
		return false
	}
	ok := false
	for range 100 {
		if found() {
			ok = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ok {
		t.Fatal("the worker's log line was never pulled to the coordinator")
	}
}

// THE POINT: Config.LogLevel sets the floor for the whole run — a line below it
// writes nothing, so the durable log holds only what was at or above the level.
func TestConfigLogLevelFiltersTheDurableLog(t *testing.T) {
	c := start(t, Config{Target: InProcess(), LogLevel: slog.LevelWarn})
	name := flow.NewName()

	err := c.Run(t.Context(), name, func(ctx flow.Context) error {
		log := ctx.Logger()
		log.Info("below the floor")
		log.Warn("at the floor")
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	lines, err := c.RunLogs(t.Context(), name)
	if err != nil {
		t.Fatalf("RunLogs: %v", err)
	}
	if len(lines) != 1 || lines[0].Message != "at the floor" {
		t.Fatalf("log = %+v, want only the Warn \"at the floor\" line", lines)
	}
}

func TestLogBytesResolves(t *testing.T) {
	cases := []struct {
		set  int64
		want int64
	}{
		{0, defaultLogBytes},
		{-1, 0},
		{8 << 20, 8 << 20},
	}
	for _, tc := range cases {
		if got := (Config{LogBytes: tc.set}).logBytes(); got != tc.want {
			t.Errorf("Config{LogBytes: %d}.logBytes() = %d, want %d", tc.set, got, tc.want)
		}
	}
}

// THE POINT: RunLogs reads a run's durable log back across its threads, so a
// finished run's logs can be inspected.
func TestRunLogsReadsBackARunsLog(t *testing.T) {
	c := start(t, Config{Target: InProcess()})
	name := flow.NewName()

	err := c.Run(t.Context(), name, func(ctx flow.Context) error {
		ctx.Logger().Info("from main")
		_, err := ctx.Spawn(func(ctx flow.Context) (int, error) {
			ctx.Logger().Warn("from child")
			return 1, nil
		}).Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	lines, err := c.RunLogs(t.Context(), name)
	if err != nil {
		t.Fatalf("RunLogs: %v", err)
	}
	got := map[string]slog.Level{}
	for _, l := range lines {
		got[l.Message] = l.Level
	}
	if got["from main"] != slog.LevelInfo || got["from child"] != slog.LevelWarn {
		t.Fatalf("RunLogs returned %+v, want an Info \"from main\" and a Warn \"from child\"", lines)
	}
}

func TestDemoteStdLog(t *testing.T) {
	prevOut, prevFlags := stdlog.Writer(), stdlog.Flags()
	t.Cleanup(func() { stdlog.SetOutput(prevOut); stdlog.SetFlags(prevFlags) })

	var passed, logged bytes.Buffer
	stdlog.SetOutput(&passed)
	stdlog.SetFlags(0)
	demoteStdLog(slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug})), "tshttpproxy: ")

	stdlog.Printf("tshttpproxy: winhttp: lookup failed")
	stdlog.Printf("something else")

	if strings.Contains(passed.String(), "tshttpproxy") || !strings.Contains(passed.String(), "something else") {
		t.Errorf("passed through %q, want only the unmarked line", passed.String())
	}
	if !strings.Contains(logged.String(), "level=DEBUG") || !strings.Contains(logged.String(), "lookup failed") {
		t.Errorf("logged %q, want the marked line at debug", logged.String())
	}
}

// THE POINT: a node's substrate logging is kept to warnings and above until its
// peers are being taken away on purpose, after which even its errors drop to
// debug rather than reporting expected failures as faults.
func TestAQuietedStreamLoggerDropsToDebug(t *testing.T) {
	var out bytes.Buffer
	var quiet atomic.Bool
	log := quietableStreamLogger(slog.New(slog.NewTextHandler(&out, nil)), &quiet)

	log.Info("per-transaction chatter")
	log.Error("a real fault")
	quiet.Store(true)
	log.Error("raft: failed to heartbeat to a peer being deleted")

	got := out.String()
	if strings.Contains(got, "chatter") || !strings.Contains(got, "a real fault") {
		t.Fatalf("before quiet, want errors only:\n%s", got)
	}
	if strings.Contains(got, "heartbeat") {
		t.Fatalf("after quiet, an error still reached an info logger:\n%s", got)
	}
}

// THE POINT: in p2p a worker's log stream lives on the workers, never on the
// coordinator, and a run's logs still read back whole: the coordinator looks
// for them across the cluster, not on its own node.
func TestAP2PWorkersLogReadsBack(t *testing.T) {
	c := start(t, Config{Workers: 2, Concurrency: 1, P2P: &P2P{ReplicationFactor: 2}, Logger: quietP2PLogger()})
	name := flow.NewName()
	err := c.Run(t.Context(), name, func(ctx flow.Context) error {
		_, err := ctx.Go(logsOnWorker, 0).Await(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !eventually(t, 10*time.Second, func() bool {
		lines, err := c.RunLogs(t.Context(), name)
		if err != nil {
			t.Fatalf("RunLogs: %v", err)
		}
		for _, l := range lines {
			if l.Message == "hello from a worker" {
				return true
			}
		}
		return false
	}) {
		t.Fatal("the worker's log line never read back")
	}
}
