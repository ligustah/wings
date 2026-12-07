package wings

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/ligustah/durable_streams/broker/client"
	"github.com/ligustah/durable_streams/broker/client/dsremote"
	"github.com/ligustah/durable_streams/broker/client/zstd"
	"github.com/ligustah/durable_streams/dsclient"
	"github.com/ligustah/wings/flow"
	"github.com/ligustah/wings/internal/payload"
)

// dialWorker opens the coordinator's connection to one worker's broker, raising
// the gRPC message limit to maxMessage: an oversized message otherwise looks
// like a dropped connection rather than failing cleanly.
func dialWorker(addr string, opts ...grpc.DialOption) (*dsremote.Client, error) {
	opts = append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		client.WithCompression(zstd.Name),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(maxMessage),
			grpc.MaxCallSendMsgSize(maxMessage),
		),
	}, opts...)
	if workerDialer != nil {
		opts = append(opts, grpc.WithContextDialer(workerDialer))
	}
	return dsremote.Dial([]string{addr}, opts...)
}

// workerDialer, when set, makes the coordinator's connections to workers. For
// tests.
var workerDialer func(ctx context.Context, addr string) (net.Conn, error)

const (
	// remoteWorkDir holds the worker binary and its data, relative to the SSH
	// user's home — the one directory every account can write without sudo.
	remoteWorkDir = "wings"
	// remoteDialTimeout bounds waiting for a deployed worker's broker to answer.
	remoteDialTimeout = 90 * time.Second
)

// launchRemote provisions n machines, deploys this program to each, and connects
// to the broker each starts. The binary is cross-compiled once and uploaded n
// times.
func (c *Cluster) launchRemote(ctx context.Context, n int, boot []*bootingMachine) ([]*workerConn, error) {
	if c.cfg.Target.prov == nil {
		return nil, errors.New("wings: Remote target has no Provisioner")
	}

	// In p2p the coordinator's own node — its cluster peer address and, on an
	// overlay, the control-plane credentials the workers enrol with — must be up
	// before any worker is deployed to join it.
	if c.cfg.P2P != nil {
		if _, err := c.sharedClient(); err != nil {
			return nil, err
		}
	}

	// The usual worker is made before any machine is paid for, so a build that
	// fails costs nothing.
	if _, err := c.workerImage(ctx, c.defaultPlatform()); err != nil {
		return nil, err
	}

	// Recorded before creation, so a crash mid-provision still leaves a note
	// naming the machine. A failure to record refuses the launch.
	leases := make([]string, n)
	for i := range leases {
		leases[i] = newLease()
		if err := c.machines.write(ctx, machineRecord{Kind: machineIntent, Lease: leases[i]}); err != nil {
			return nil, err
		}
	}

	c.bootLeased(boot, leases)

	machines, perr := c.cfg.Target.prov.Provision(ctx, leases)
	c.bootSupplied(boot, machines)
	for _, m := range machines {
		c.spend.acquired(m, time.Now())
	}
	if perr != nil {
		perr = fmt.Errorf("wings: provision %d machines: %w", n, perr)
		// The intents of those not supplied stay open as failed: a machine may
		// exist despite the error.
		got := map[string]bool{}
		for _, m := range machines {
			got[m.ID()] = true
		}
		var missing []string
		for _, lease := range leases {
			if !got[lease] {
				missing = append(missing, lease)
				_ = c.machines.write(context.WithoutCancel(ctx), machineRecord{
					Kind: machineFailed, Lease: lease, Err: perr.Error(),
				})
			}
		}
		// Now rather than at Stop, or a cloud out of capacity for days would leave
		// thousands to look up. Interrupted, they are Stop's.
		if ctx.Err() == nil {
			if err := c.releaseLeases(ctx, missing, true); err != nil {
				c.log.Warn("wings: could not make sure machines not supplied are gone; looking again at shutdown", "err", err)
			}
		}
	}
	if len(machines) == 0 {
		return nil, perr
	}
	conns, err := c.deployAll(ctx, machines)
	return conns, errors.Join(perr, err)
}

// deployAll puts the worker onto every machine and connects to each. It returns
// those that came up, with why the others did not; a machine that failed is
// released.
func (c *Cluster) deployAll(ctx context.Context, machines []Machine) ([]*workerConn, error) {
	conns := make([]*workerConn, len(machines))
	errs := make([]error, len(machines))

	var wg sync.WaitGroup
	for i, m := range machines {
		wg.Go(func() {
			id := c.workerID("remote")
			image, err := c.workerImage(ctx, c.platformOf(m))
			if err != nil {
				errs[i] = err
				return
			}
			conns[i], errs[i] = c.deploy(ctx, m, image, id)
			if errs[i] == nil {
				conns[i].lease = m.ID()
				errs[i] = c.machines.write(ctx, machineRecord{
					Kind: machineReady, Lease: m.ID(), Worker: id,
				})
			}
		})
	}
	wg.Wait()

	var up []*workerConn
	release := context.WithoutCancel(ctx)
	for i, m := range machines {
		if errs[i] == nil {
			up = append(up, conns[i])
			continue
		}
		wg.Go(func() {
			if conns[i] != nil {
				conns[i].machine = nil // discard's to close
				_ = conns[i].close(release)
			}
			c.discard(release, m, errs[i])
		})
	}
	wg.Wait()
	return up, errors.Join(errs...)
}

// discard deletes a machine that cannot be used. Its lease stays open if that
// fails, for Stop or the next Start to try again.
func (c *Cluster) discard(ctx context.Context, m Machine, why error) {
	err := m.Close(ctx)
	c.spend.releasedLease(m.ID(), time.Now())
	if err != nil {
		c.log.Warn("wings: could not delete a machine; trying again at shutdown", "lease", m.ID(), "err", err)
		return
	}
	_ = c.machines.write(ctx, machineRecord{Kind: machineReleased, Lease: m.ID(), Err: why.Error()})
}

// releaseTimeout bounds deleting machines by lease.
const releaseTimeout = 10 * time.Minute

// releaseLeases deletes whatever exists for leases and, with record, closes them
// once nothing does. With a provider that is no [Releaser] they are left open.
func (c *Cluster) releaseLeases(ctx context.Context, leases []string, record bool) error {
	rel, ok := c.cfg.Target.prov.(Releaser)
	if !ok || len(leases) == 0 {
		return nil
	}
	relCtx, cancel := context.WithTimeout(ctx, releaseTimeout)
	defer cancel()
	if err := rel.Release(relCtx, leases); err != nil {
		return fmt.Errorf("wings: machines may still be running and billing: %w", err)
	}
	recs := make([]machineRecord, len(leases))
	for i, lease := range leases {
		c.spend.releasedLease(lease, time.Now())
		recs[i] = machineRecord{Kind: machineReleased, Lease: lease}
	}
	if !record {
		return nil
	}
	writeCtx, stop := context.WithTimeout(ctx, teardownGrace)
	defer stop()
	if err := c.machines.write(writeCtx, recs...); err != nil {
		c.log.Warn("wings: could not record machines as released", "err", err)
	}
	return nil
}

// reattach recovers the machines a previous coordinator left running: every
// unreleased lease is offered to the provisioner, and what comes back is resumed
// or destroyed. A machine whose worker has died is destroyed, not redeployed.
func (c *Cluster) reattach(ctx context.Context) ([]*workerConn, error) {
	if c.cfg.Target.kind != targetRemote || c.cfg.Target.prov == nil {
		return nil, nil
	}
	leases, err := c.machines.outstanding(ctx)
	if err != nil {
		return nil, err
	}
	if len(leases) == 0 {
		return nil, nil
	}

	re, ok := c.cfg.Target.prov.(Reattacher)
	if !ok {
		// Nothing can be recovered; say so loudly, since those machines may still
		// be billing, and close the record so it is not retried forever.
		c.log.Error("wings: machines were left running by a previous run and this provider "+
			"cannot reattach; they must be cleaned up by hand",
			"leases", leases, "provider", fmt.Sprintf("%T", c.cfg.Target.prov))
		for _, lease := range leases {
			_ = c.machines.write(ctx, machineRecord{
				Kind: machineReleased, Lease: lease, Err: "provider cannot reattach; not cleaned up",
			})
		}
		return nil, nil
	}

	c.log.Info("wings: looking for machines left by a previous run", "leases", len(leases))
	found, err := re.Reattach(ctx, leases)
	if err != nil {
		return nil, fmt.Errorf("wings: reattach: %w", err)
	}

	alive := map[string]Machine{}
	for _, m := range found {
		alive[m.ID()] = m
		c.spend.acquired(m, time.Now())
	}
	var missing []string
	for _, lease := range leases {
		if _, ok := alive[lease]; !ok {
			missing = append(missing, lease)
		}
	}
	// Missing can also mean unreachable, so only a Releaser can tell those are gone.
	if _, ok := re.(Releaser); ok {
		if err := c.releaseLeases(ctx, missing, true); err != nil {
			c.log.Warn("wings: could not clean up after machines that did not come back; looking again at shutdown", "err", err)
		}
	} else {
		for _, lease := range missing {
			_ = c.machines.write(ctx, machineRecord{
				Kind: machineReleased, Lease: lease, Err: "not found on reattach",
			})
		}
	}
	if len(found) == 0 {
		return nil, nil
	}

	// All at once: a dial to a worker that is not answering costs its whole
	// timeout, and serially those add up to minutes.
	conns := make([]*workerConn, len(found))
	release := context.WithoutCancel(ctx)
	var wg sync.WaitGroup
	for i, m := range found {
		wg.Go(func() {
			w, err := c.reconnect(ctx, m)
			if err != nil {
				c.log.Warn("wings: could not resume a recovered machine, destroying it",
					"lease", m.ID(), "err", err)
				c.discard(release, m, err)
				return
			}
			conns[i] = w
		})
	}
	wg.Wait()

	var out []*workerConn
	for _, w := range conns {
		if w != nil {
			out = append(out, w)
		}
	}
	if len(out) > 0 {
		c.log.Info("wings: resumed machines from a previous run", "workers", len(out))
	}
	return out, nil
}

// reconnect opens a tunnel to a recovered machine and picks its worker back up.
// The binary is already there and running detached, so this only re-establishes
// access.
func (c *Cluster) reconnect(ctx context.Context, m Machine) (*workerConn, error) {
	// The worker's streams are named after its id, so recovering the name
	// recovers the queue. Asked first: a machine with no recorded worker has
	// nothing to dial.
	id, err := c.workerIDFor(ctx, m.ID())
	if err != nil {
		return nil, err
	}
	if c.cfg.P2P != nil {
		return c.reconnectP2P(ctx, m, id)
	}

	local, err := m.Forward(ctx, defaultRemotePort)
	if err != nil {
		return nil, fmt.Errorf("wings: tunnel to %s: %w", m.ID(), err)
	}

	pulled := c.newPullMeter()
	backend, err := dialUntilReady(ctx, local, m.ID())
	if err != nil {
		return nil, withWorkerLog(ctx, m, fmt.Errorf("wings: worker on %s did not answer: %w", m.ID(), err))
	}

	w, err := c.connectBackend(id, local, backend, pulled)
	if err != nil {
		_ = backend.Close()
		return nil, err
	}
	w.machine = m
	w.lease = m.ID()
	return w, nil
}

// workerIDFor recovers the worker id that was running on a machine.
func (c *Cluster) workerIDFor(ctx context.Context, lease string) (string, error) {
	id, err := c.machines.workerFor(ctx, lease)
	if err != nil {
		return "", err
	}
	if id == "" {
		return "", fmt.Errorf("wings: machine %s has no recorded worker; it never finished starting one", lease)
	}
	return id, nil
}

// deploy puts the worker on one machine and connects to it.
func (c *Cluster) deploy(ctx context.Context, m Machine, image *workerImage, id string) (*workerConn, error) {
	remoteBin := path.Join(remoteWorkDir, "worker")

	if err := installWorker(ctx, m, image, remoteBin, c.log); err != nil {
		return nil, err
	}

	if c.cfg.P2P != nil {
		return c.deployP2P(ctx, m, id, remoteBin)
	}

	env := map[string]string{
		envMode:     modeWorker,
		envWorkerID: id,
		// Loopback only: the broker authenticates nobody, so the tunnel is what
		// keeps it off the internet.
		envListen: fmt.Sprintf("127.0.0.1:%d", defaultRemotePort),
		envDir:    path.Join(remoteWorkDir, "data"),

		envCompression: fmt.Sprint(int(streamCompression)),
		envLogLevel:    fmt.Sprint(int(logLevel)),
		envLogBytes:    fmt.Sprint(logBudgetBytes),

		envOrphanAfter: orphanAfter.String(),
	}
	c.cfg.setSlotsEnv(env)
	if c.cfg.JobTimeout > 0 {
		env[envJobTimeout] = c.cfg.JobTimeout.String()
	}
	if ci := c.cfg.commitInterval(); ci > 0 {
		env[envCommitInterval] = ci.String()
	}
	if c.cfg.PreemptAfter > 0 {
		env[envPreemptAfter] = c.cfg.PreemptAfter.String()
	}

	c.log.Debug("wings: starting worker", "machine", m.ID())
	if err := m.Start(ctx, remoteBin, env); err != nil {
		return nil, fmt.Errorf("wings: start worker on %s: %w", m.ID(), err)
	}

	local, err := m.Forward(ctx, defaultRemotePort)
	if err != nil {
		return nil, fmt.Errorf("wings: tunnel to %s: %w", m.ID(), err)
	}

	// The broker is still booting, so the first dials fail; poll for it.
	pulled := c.newPullMeter()
	backend, err := dialUntilReady(ctx, local, m.ID())
	if err != nil {
		return nil, withWorkerLog(ctx, m, err)
	}

	w, err := c.connectBackend(id, local, backend, pulled)
	if err != nil {
		_ = backend.Close()
		return nil, err
	}
	w.machine = m
	c.log.Info("wings: remote worker ready", "worker", id, "machine", m.ID(), "via", local)
	return w, nil
}

// deployP2P starts an uploaded worker as a node of the replicated cluster that
// joins the coordinator over the overlay, rather than a broker the coordinator
// tunnels to. The coordinator reaches its streams through the routing client, as
// with a local p2p worker, so there is nothing to forward.
func (c *Cluster) deployP2P(ctx context.Context, m Machine, id, remoteBin string) (*workerConn, error) {
	env := map[string]string{
		envMode:     modeWorker,
		envWorkerID: id,
		envDir:      path.Join(remoteWorkDir, "data"),
		envP2PJoin:  c.p2p.peerAddr,

		envCompression: fmt.Sprint(int(streamCompression)),
		envLogLevel:    fmt.Sprint(int(logLevel)),
		envLogBytes:    fmt.Sprint(logBudgetBytes),
	}
	if rf := c.cfg.P2P.ReplicationFactor; rf > 0 {
		env[envP2PRF] = fmt.Sprint(rf)
	}
	if c.overlayControl != "" {
		env[envP2POverlayControl] = c.overlayControl
		env[envP2POverlayAuthKey] = c.overlayAuthKey
	}
	c.cfg.setSlotsEnv(env)
	if c.cfg.JobTimeout > 0 {
		env[envJobTimeout] = c.cfg.JobTimeout.String()
	}
	if ci := c.cfg.commitInterval(); ci > 0 {
		env[envCommitInterval] = ci.String()
	}
	if c.cfg.PreemptAfter > 0 {
		env[envPreemptAfter] = c.cfg.PreemptAfter.String()
	}

	c.log.Info("wings: starting p2p worker", "machine", m.ID(), "worker", id)
	if err := m.Start(ctx, remoteBin, env); err != nil {
		return nil, fmt.Errorf("wings: start worker on %s: %w", m.ID(), err)
	}

	client, err := c.sharedClient()
	if err != nil {
		return nil, err
	}
	// The worker joins over the overlay and declares its streams cluster-wide; the
	// coordinator waits for those rather than for a broker to answer, then reads
	// them through the routing client.
	if err := c.awaitWorkerStreams(ctx, client, id); err != nil {
		return nil, withWorkerLog(ctx, m, fmt.Errorf("wings: worker on %s never joined the cluster: %w", m.ID(), err))
	}
	w, err := c.connect(id, client, false)
	if err != nil {
		return nil, err
	}
	w.machine = m
	c.log.Info("wings: remote p2p worker ready", "worker", id, "machine", m.ID())
	return w, nil
}

// awaitWorkerStreams blocks until the worker's job stream is placed across the
// cluster — the sign its node has joined and declared its streams — or the dial
// timeout expires.
func (c *Cluster) awaitWorkerStreams(ctx context.Context, client *dsclient.Client, id string) error {
	ctx, cancel := context.WithTimeout(ctx, remoteDialTimeout)
	defer cancel()
	for {
		ok, err := flow.StreamAvailable(ctx, client, jobStreamFor(id))
		if err == nil && ok {
			return nil
		}
		select {
		case <-ctx.Done():
			if err != nil {
				return err
			}
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// reconnectP2P picks a recovered p2p worker back up. It serves no broker to
// tunnel to: its node rejoins the coordinator's on its own, and its streams are
// read through the routing client, as when it was deployed.
func (c *Cluster) reconnectP2P(ctx context.Context, m Machine, id string) (*workerConn, error) {
	client, err := c.sharedClient()
	if err != nil {
		return nil, err
	}
	if err := c.awaitWorkerStreams(ctx, client, id); err != nil {
		return nil, withWorkerLog(ctx, m, fmt.Errorf("wings: worker on %s did not rejoin the cluster: %w", m.ID(), err))
	}
	w, err := c.connect(id, client, false)
	if err != nil {
		return nil, err
	}
	w.machine = m
	w.lease = m.ID()
	return w, nil
}

// workerLogLines is how much of a failed worker's own output its error carries.
const workerLogLines = 30

// withWorkerLog adds the tail of the worker's own output to err, when m can show
// it: a worker that never came up usually said why before it exited.
func withWorkerLog(ctx context.Context, m Machine, err error) error {
	wl, ok := m.(WorkerLogger)
	if !ok {
		return err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
	defer cancel()
	tail, lerr := wl.WorkerLog(ctx, workerLogLines)
	if lerr != nil || strings.TrimSpace(tail) == "" {
		return err
	}
	return fmt.Errorf("%w\nthe worker's last output on %s:\n%s", err, m.ID(), strings.TrimRight(tail, "\n"))
}

func dialUntilReady(ctx context.Context, addr, machineID string) (*dsremote.Client, error) {
	deadline, cancel := context.WithTimeout(ctx, remoteDialTimeout)
	defer cancel()

	var lastErr error
	for {
		backend, err := dialWorker(addr)
		if err == nil {
			// A dial can succeed before the broker serves, so ask it something.
			if _, err = backend.ListStreams(deadline); err == nil {
				return backend, nil
			}
			_ = backend.Close()
		}
		lastErr = err

		select {
		case <-deadline.Done():
			if ctx.Err() != nil {
				return nil, fmt.Errorf("wings: gave up waiting for the worker on %s: %w", machineID, ctx.Err())
			}
			return nil, fmt.Errorf("wings: worker on %s never answered at %s within %s: %w",
				machineID, addr, remoteDialTimeout, lastErr)
		case <-time.After(2 * time.Second):
		}
	}
}

// workerImage is the worker to deploy: gzipped bytes embedded in the
// coordinator, or a path to a cross-compiled binary.
type workerImage struct {
	path string // cross-compiled; empty when embedded
	size int64

	gz     []byte
	sha256 string
}

// open returns a fresh reader over the uncompressed image, safe to call
// concurrently for the parallel deploys.
func (w *workerImage) open() (io.ReadCloser, error) {
	if w.path == "" {
		zr, err := gzip.NewReader(bytes.NewReader(w.gz))
		if err != nil {
			return nil, fmt.Errorf("wings: decompress embedded worker: %w", err)
		}
		return zr, nil
	}
	f, err := os.Open(w.path)
	if err != nil {
		return nil, fmt.Errorf("wings: open worker binary: %w", err)
	}
	return f, nil
}

// platformOf is the platform m's worker is built for.
func (c *Cluster) platformOf(m Machine) string {
	if p, ok := m.(Platformed); ok && p.Platform() != "" {
		return p.Platform()
	}
	return c.defaultPlatform()
}

// defaultPlatform is the platform of a machine that does not say: the one
// worker embedded, or else BuildConfig's.
func (c *Cluster) defaultPlatform() string {
	if ps := payload.Platforms(); len(ps) == 1 {
		return ps[0]
	}
	goos, goarch := cmp.Or(c.cfg.Build.GOOS, "linux"), cmp.Or(c.cfg.Build.GOARCH, "amd64")
	return goos + "/" + goarch
}

// workerImage is the worker to deploy on platform: the one embedded by `wings
// build`, or a cross-compiled fallback that needs a Go toolchain and the module
// source. Each platform's is made once.
func (c *Cluster) workerImage(ctx context.Context, platform string) (*workerImage, error) {
	c.imagesMu.Lock()
	defer c.imagesMu.Unlock()
	if img := c.images[platform]; img != nil {
		return img, nil
	}
	img, err := c.makeWorkerImage(ctx, platform)
	if err != nil {
		return nil, err
	}
	if c.images == nil {
		c.images = map[string]*workerImage{}
	}
	c.images[platform] = img
	return img, nil
}

func (c *Cluster) makeWorkerImage(ctx context.Context, platform string) (*workerImage, error) {
	blob, gz, meta, err := payload.Get(platform)
	if err == nil {
		c.log.Info("wings: using embedded worker", "platform", meta.Platform(), "bytes", meta.Size)
		sum := sha256.Sum256(blob)
		return &workerImage{size: int64(len(blob)), gz: gz, sha256: hex.EncodeToString(sum[:])}, nil
	}
	if errors.Is(err, payload.ErrNoPlatform) {
		return nil, fmt.Errorf("%w; build with `wings build -worker %s` to embed one",
			err, strings.Join(append(payload.Platforms(), platform), ","))
	}
	if !errors.Is(err, payload.ErrNoPayload) {
		return nil, err
	}

	c.log.Info("wings: this binary carries no worker; cross-compiling one " +
		"(build with `wings build` to embed it and drop the toolchain requirement)")
	build := c.cfg.Build
	build.GOOS, build.GOARCH, _ = strings.Cut(platform, "/")
	bin, err := buildWorker(ctx, build, filepath.Join(c.buildDir(), strings.ReplaceAll(platform, "/", "-")), c.log)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(bin)
	if err != nil {
		return nil, fmt.Errorf("wings: read cross-compiled worker: %w", err)
	}
	var packed bytes.Buffer
	zw := gzip.NewWriter(&packed)
	if _, err := zw.Write(raw); err != nil {
		return nil, fmt.Errorf("wings: compress cross-compiled worker: %w", err)
	}
	if err := zw.Close(); err != nil {
		return nil, fmt.Errorf("wings: compress cross-compiled worker: %w", err)
	}
	sum := sha256.Sum256(raw)
	return &workerImage{path: bin, size: int64(len(raw)), gz: packed.Bytes(), sha256: hex.EncodeToString(sum[:])}, nil
}

// installWorker puts the image at remoteBin. A [Runner] machine that already
// has it is left alone, and otherwise gets it compressed; any other machine,
// or a Runner whose unpack fails, gets the raw bytes.
func installWorker(ctx context.Context, m Machine, image *workerImage, remoteBin string, log *slog.Logger) error {
	r, ok := m.(Runner)
	if !ok || image.gz == nil {
		return uploadRaw(ctx, m, image, remoteBin, log)
	}
	if out, err := r.Run(ctx, "sha256sum "+shellQuote(remoteBin)+" 2>/dev/null"); err == nil && firstField(out) == image.sha256 {
		log.Info("wings: worker already on machine", "machine", m.ID())
		return nil
	}

	log.Debug("wings: uploading compressed worker", "machine", m.ID(), "bytes", len(image.gz))
	gzPath := remoteBin + ".gz"
	if err := m.Upload(ctx, bytes.NewReader(image.gz), int64(len(image.gz)), gzPath); err != nil {
		return fmt.Errorf("wings: upload to %s: %w", m.ID(), err)
	}
	unpack := fmt.Sprintf("gunzip -f %s && chmod 755 %s && sha256sum %s",
		shellQuote(gzPath), shellQuote(remoteBin), shellQuote(remoteBin))
	out, err := r.Run(ctx, unpack)
	if err == nil && firstField(out) == image.sha256 {
		return nil
	}
	if err == nil {
		err = fmt.Errorf("unpacked worker hashes to %q, want %s", firstField(out), image.sha256)
	}
	log.Warn("wings: compressed upload failed; sending the worker uncompressed", "machine", m.ID(), "err", err)
	return uploadRaw(ctx, m, image, remoteBin, log)
}

func uploadRaw(ctx context.Context, m Machine, image *workerImage, remoteBin string, log *slog.Logger) error {
	log.Info("wings: uploading worker", "machine", m.ID(), "bytes", image.size)
	src, err := image.open()
	if err != nil {
		return err
	}
	defer src.Close()
	if err := m.Upload(ctx, src, image.size, remoteBin); err != nil {
		return fmt.Errorf("wings: upload to %s: %w", m.ID(), err)
	}
	return nil
}

func firstField(s string) string {
	if f := strings.Fields(s); len(f) > 0 {
		return f[0]
	}
	return ""
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func (c *Cluster) buildDir() string {
	return filepath.Join(c.dir, "build")
}
