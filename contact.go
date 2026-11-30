package wings

import (
	"context"
	"errors"
	"log/slog"
	"os/exec"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

// A cloud worker whose coordinator is gone for good would bill until someone
// noticed. Its coordinator holds streams open on the worker's broker for as long
// as it lives, so a broker that has served nothing for orphanAfter has been
// abandoned, and the worker stops its own machine. A coordinator restarted within
// that time reattaches as before.

// orphanAfter is how long a cloud worker waits without its coordinator before it
// stops its machine.
var orphanAfter = 15 * time.Minute

// errOrphaned ends a worker process that stopped its machine.
var errOrphaned = errors.New("wings: no word from the coordinator; stopped this machine")

// contactWatch tracks when a broker last served anyone: never quiet while a call
// is in flight, so a coordinator's open subscriptions keep it in contact.
type contactWatch struct {
	mu     sync.Mutex
	active int
	last   time.Time
}

func newContactWatch(now time.Time) *contactWatch { return &contactWatch{last: now} }

func (w *contactWatch) begin() {
	w.mu.Lock()
	w.active++
	w.mu.Unlock()
}

func (w *contactWatch) end(now time.Time) {
	w.mu.Lock()
	w.active--
	w.last = now
	w.mu.Unlock()
}

// quietFor is how long nothing has been served, 0 while a call is in flight.
func (w *contactWatch) quietFor(now time.Time) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.active > 0 {
		return 0
	}
	return now.Sub(w.last)
}

// serverOptions count every call and close connections whose peer has gone
// silent, so a coordinator lost without a clean disconnect still ends its calls.
func (w *contactWatch) serverOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			w.begin()
			defer func() { w.end(time.Now()) }()
			return h(ctx, req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			w.begin()
			defer func() { w.end(time.Now()) }()
			return h(srv, ss)
		}),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: time.Minute, Timeout: 20 * time.Second}),
	}
}

// watchOrphan checks every interval and, once the broker has been quiet for
// after, logs why and calls stop.
func watchOrphan(ctx context.Context, w *contactWatch, after, every time.Duration, log *slog.Logger, stop func()) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			if quiet := w.quietFor(now); quiet >= after {
				log.Warn("wings: no word from the coordinator; stopping this machine", "quiet", quiet.Round(time.Second))
				stop()
				return
			}
		}
	}
}

// stopMachine runs command, if any, to stop the machine this worker is on.
func stopMachine(command string, log *slog.Logger) {
	if command == "" {
		return
	}
	f := strings.Fields(command)
	if out, err := exec.Command(f[0], f[1:]...).CombinedOutput(); err != nil {
		log.Error("wings: could not stop this machine", "command", command, "err", err, "output", string(out))
	}
}
