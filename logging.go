package wings

import (
	"context"
	"io"
	stdlog "log"
	"log/slog"
	"strings"
)

// streamLogger filters the durable-streams substrate to warnings and above; its
// INFO is a line per transaction, which buries wings' own logging.
func streamLogger(base *slog.Logger) *slog.Logger {
	return slog.New(&levelFilter{inner: base.Handler(), min: slog.LevelWarn})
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
}

func (f *levelFilter) Enabled(ctx context.Context, l slog.Level) bool {
	return l >= f.min && f.inner.Enabled(ctx, l)
}

func (f *levelFilter) Handle(ctx context.Context, r slog.Record) error {
	return f.inner.Handle(ctx, r)
}

func (f *levelFilter) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &levelFilter{inner: f.inner.WithAttrs(attrs), min: f.min}
}

func (f *levelFilter) WithGroup(name string) slog.Handler {
	return &levelFilter{inner: f.inner.WithGroup(name), min: f.min}
}
