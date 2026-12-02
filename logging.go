package wings

import (
	"context"
	"io"
	stdlog "log"
	"log/slog"
	"strings"
	"sync/atomic"
)

// streamLogger filters the durable-streams substrate to warnings and above; its
// INFO is a line per transaction, which buries wings' own logging.
func streamLogger(base *slog.Logger) *slog.Logger {
	return slog.New(&levelFilter{inner: base.Handler(), min: slog.LevelWarn})
}

// quietableStreamLogger is streamLogger, silenced to debug once quiet is set:
// for a node whose peers are about to be torn down on purpose, where every
// replication and consensus failure that follows is expected.
func quietableStreamLogger(base *slog.Logger, quiet *atomic.Bool) *slog.Logger {
	return slog.New(&levelFilter{inner: base.Handler(), min: slog.LevelWarn, quiet: quiet})
}

// demoteStdLog sends the standard log package's lines that mention one of marks
// to log at debug, and the rest on to where they went before. Install it after
// [slog.SetDefault]. Tailscale's Windows proxy probe logs this way, and would
// otherwise print a harmless lookup failure at INFO on every node.
func demoteStdLog(log *slog.Logger, marks ...string) {
	stdlog.SetOutput(&demoter{next: stdlog.Writer(), log: log, marks: marks})
}

type demoter struct {
	next  io.Writer
	log   *slog.Logger
	marks []string
}

func (d *demoter) Write(p []byte) (int, error) {
	line := strings.TrimRight(string(p), "\n")
	for _, m := range d.marks {
		if strings.Contains(line, m) {
			d.log.Debug(line)
			return len(p), nil
		}
	}
	return d.next.Write(p)
}

type levelFilter struct {
	inner slog.Handler
	min   slog.Level
	quiet *atomic.Bool
}

func (f *levelFilter) Enabled(ctx context.Context, l slog.Level) bool {
	if f.quiet != nil && f.quiet.Load() {
		return f.inner.Enabled(ctx, slog.LevelDebug)
	}
	return l >= f.min && f.inner.Enabled(ctx, l)
}

func (f *levelFilter) Handle(ctx context.Context, r slog.Record) error {
	if (f.quiet != nil && f.quiet.Load()) || expectedStreamWarning(r.Message) {
		r.Level = slog.LevelDebug
		if !f.inner.Enabled(ctx, r.Level) {
			return nil
		}
	}
	return f.inner.Handle(ctx, r)
}

// expectedStreamWarnings start substrate warnings that wings' own doing explains,
// so they say nothing to whoever reads the log: wings deletes a settled job's
// streams while a pull's transaction may still name them.
var expectedStreamWarnings = []string{
	"a participant's stream was deleted, so its marker has nowhere to go",
}

func expectedStreamWarning(msg string) bool {
	for _, w := range expectedStreamWarnings {
		if strings.HasPrefix(msg, w) {
			return true
		}
	}
	return false
}

func (f *levelFilter) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &levelFilter{inner: f.inner.WithAttrs(attrs), min: f.min, quiet: f.quiet}
}

func (f *levelFilter) WithGroup(name string) slog.Handler {
	return &levelFilter{inner: f.inner.WithGroup(name), min: f.min, quiet: f.quiet}
}
