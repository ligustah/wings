package wings

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime/debug"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"time"
)

// errorLogName is the file in a coordinator's data directory that keeps wings'
// warnings and errors across runs.
const errorLogName = "wings.log"

// stallDumpEvery bounds how often a stall's goroutines are written down.
const stallDumpEvery = 10 * time.Minute

// keptErrors is where a coordinator keeps what it would otherwise print only to
// a terminal: wings' warnings and errors, the process's crash output, and the
// goroutines of a stall.
type keptErrors struct {
	dir   string
	crash string
	// dumped is when a stall's goroutines were last written down, in unix nanoseconds.
	dumped atomic.Int64
}

// crashMu guards crashOwner, the file the process's crash output goes to: a
// process-wide setting, which a cluster stopping must not take from another.
var (
	crashMu    sync.Mutex
	crashOwner string
)

// keepErrors appends log's warnings and errors to wings.log in dir and sends an
// unrecovered panic or fatal error, with every goroutine's stack, to a crash file
// there as well as stderr. A file it cannot open is warned about and skipped.
func keepErrors(dir string, log *slog.Logger) (*slog.Logger, *keptErrors) {
	k := &keptErrors{dir: dir}
	kept := appendFile(filepath.Join(dir, errorLogName))
	log = slog.New(teeHandler{log.Handler(), slog.NewTextHandler(kept, &slog.HandlerOptions{Level: slog.LevelWarn})})

	name := filepath.Join(dir, fmt.Sprintf("crash-%s-%d.log", time.Now().Format("20060102T150405"), os.Getpid()))
	f, err := os.Create(name)
	if err != nil {
		log.Warn("wings: a crash will not be kept on disk", "err", err)
		return log, k
	}
	crashMu.Lock()
	defer crashMu.Unlock()
	// The process has one crash output, which takes its own handle on the file and
	// closes the one it replaces: a coordinator abandoned without a Stop gives up
	// its file to this one.
	err = debug.SetCrashOutput(f, debug.CrashOptions{})
	f.Close()
	if err != nil {
		log.Warn("wings: a crash will not be kept on disk", "err", err)
		os.Remove(name)
		return log, k
	}
	if crashOwner != "" {
		removeIfEmpty(crashOwner)
	}
	crashOwner, k.crash = name, name
	return log, k
}

// removeIfEmpty removes the file name if nothing was written to it.
func removeIfEmpty(name string) {
	if info, err := os.Stat(name); err == nil && info.Size() == 0 {
		os.Remove(name)
	}
}

// appendFile appends each write to the file it names, holding it open only for
// the write: an abandoned coordinator leaves nothing open.
type appendFile string

func (a appendFile) Write(p []byte) (int, error) {
	f, err := os.OpenFile(string(a), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return 0, err
	}
	n, err := f.Write(p)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return n, err
}

// workerDumpName is the file a worker writes its goroutines to, in its
// temporary directory, when sent SIGUSR1.
const workerDumpName = "wings-worker-goroutines.txt"

// dumpStall writes every goroutine's stack, after why, to a stall-*.txt file in
// the data directory, at most once per stallDumpEvery, so a stall can be read
// after the fact. It reports whether it wrote one.
func (k *keptErrors) dumpStall(log *slog.Logger, why string) bool {
	if k == nil || k.dir == "" {
		return false
	}
	now := time.Now()
	last := k.dumped.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < stallDumpEvery || !k.dumped.CompareAndSwap(last, now.UnixNano()) {
		return false
	}
	name := filepath.Join(k.dir, fmt.Sprintf("stall-%s-%d.txt", now.Format("20060102T150405"), os.Getpid()))
	f, err := os.Create(name)
	if err != nil {
		log.Warn("wings: could not keep a stall's goroutines", "err", err)
		return false
	}
	_, err = fmt.Fprintf(f, "%s\n\n", why)
	if err == nil {
		err = pprof.Lookup("goroutine").WriteTo(f, 2)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		log.Warn("wings: could not keep a stall's goroutines", "file", name, "err", err)
		return false
	}
	log.Warn("wings: kept the goroutines of a stall", "why", why, "file", name)
	return true
}

// keepWorkerDump writes a worker's goroutine dump beside the coordinator's.
func (k *keptErrors) keepWorkerDump(log *slog.Logger, worker, dump string) {
	if k == nil || k.dir == "" {
		return
	}
	name := filepath.Join(k.dir, fmt.Sprintf("stall-%s-worker-%s.txt", time.Now().Format("20060102T150405"), worker))
	if err := os.WriteFile(name, []byte(dump), 0o644); err != nil {
		log.Warn("wings: could not keep a worker's goroutines", "worker", worker, "err", err)
		return
	}
	log.Warn("wings: kept the goroutines of a stalled worker", "worker", worker, "file", name)
}

// close releases the crash file, removing it if nothing was written to it.
func (k *keptErrors) close() {
	if k == nil || k.crash == "" {
		return
	}
	crashMu.Lock()
	defer crashMu.Unlock()
	if crashOwner == k.crash {
		_ = debug.SetCrashOutput(nil, debug.CrashOptions{})
		crashOwner = ""
		removeIfEmpty(k.crash)
	}
}

// teeHandler sends each record to both handlers, each judging its own level.
type teeHandler struct{ a, b slog.Handler }

func (t teeHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return t.a.Enabled(ctx, l) || t.b.Enabled(ctx, l)
}

func (t teeHandler) Handle(ctx context.Context, r slog.Record) error {
	var err error
	if t.a.Enabled(ctx, r.Level) {
		err = t.a.Handle(ctx, r.Clone())
	}
	if t.b.Enabled(ctx, r.Level) {
		if berr := t.b.Handle(ctx, r); err == nil {
			err = berr
		}
	}
	return err
}

func (t teeHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return teeHandler{t.a.WithAttrs(attrs), t.b.WithAttrs(attrs)}
}

func (t teeHandler) WithGroup(name string) slog.Handler {
	return teeHandler{t.a.WithGroup(name), t.b.WithGroup(name)}
}
