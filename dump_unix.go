//go:build unix

package wings

import (
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/pprof"
	"syscall"
)

// dumpGoroutinesOnSignal writes every goroutine's stack to workerDumpPath each
// time the process is sent SIGUSR1, so a coordinator can read a remote worker's
// state over SSH while a stall is live.
func dumpGoroutinesOnSignal(log *slog.Logger) {
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGUSR1)
	go func() {
		for range sigs {
			path := workerDumpPath()
			tmp := path + ".tmp"
			f, err := os.Create(tmp)
			if err != nil {
				log.Warn("wings: could not write the goroutine dump", "err", err)
				continue
			}
			err = pprof.Lookup("goroutine").WriteTo(f, 2)
			if cerr := f.Close(); err == nil {
				err = cerr
			}
			if err == nil {
				err = os.Rename(tmp, path)
			}
			if err != nil {
				log.Warn("wings: could not write the goroutine dump", "err", err)
			}
		}
	}()
}

// workerDumpPath is where a worker writes its goroutine dump.
func workerDumpPath() string { return filepath.Join(os.TempDir(), workerDumpName) }
