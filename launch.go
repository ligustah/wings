package wings

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
)

// readyTimeout bounds how long we wait for a worker to announce its address; a
// cold machine may still be unpacking its binary.
const readyTimeout = 2 * time.Minute

// launchInProcess runs workers as goroutines on the cluster's own embedded
// instance. They still talk through dsclient over per-worker streams, the same
// as a remote worker; only the backend differs.
func (c *Cluster) launchInProcess(ctx context.Context, n int) ([]*workerConn, error) {
	client, err := c.sharedClient()
	if err != nil {
		return nil, err
	}

	var out []*workerConn
	for range n {
		id := c.workerID("inproc")
		node, err := newWorkerNode(ctx, client, id, c.cfg.localSlots(), c.cfg.JobTimeout, c.cfg.commitInterval(), c.log)
		if err != nil {
			return nil, closePartial(ctx, out, err)
		}
		node.preemptAfter = c.cfg.PreemptAfter

		// ownsClient false: the engine outlives any one worker.
		w, err := c.connect(id, client, false)
		if err != nil {
			return nil, closePartial(ctx, out, err)
		}
		w.node = node

		// Bound to the worker's context, so retiring one ends only its loop.
		w.wg.Go(func() {
			if err := node.run(w.ctx); err != nil && w.ctx.Err() == nil && !node.leaving.Load() {
				c.log.Error("wings: in-process worker stopped", "worker", id, "err", err)
			}
		})

		out = append(out, w)
	}
	return out, nil
}

// launchP2P runs each worker as a goroutine on its own node of the replicated
// cluster — an observer that joins the coordinator and holds replicas, so the
// cluster's stream data lives on more than the coordinator. The coordinator
// reaches every worker's streams through its own routing client, as in-process.
func (c *Cluster) launchP2P(ctx context.Context, n int) ([]*workerConn, error) {
	client, err := c.sharedClient()
	if err != nil {
		return nil, err
	}

	var out []*workerConn
	for range n {
		id := c.workerID("p2p")
		wn, err := startP2PNode(ctx, p2pNodeConfig{
			id:                id,
			dir:               filepath.Join(c.dir, id),
			observer:          true,
			join:              c.p2p.peerAddr,
			replicationFactor: c.cfg.P2P.ReplicationFactor,
			placementFor:      streamPlacement,
			log:               c.log,
		})
		if err != nil {
			return nil, closePartial(ctx, out, err)
		}
		// The observer must have joined and learned the controller before it can
		// place its own streams.
		if err := wn.awaitReady(ctx); err != nil {
			wn.close()
			return nil, closePartial(ctx, out, err)
		}

		// The worker runs on its own node's client, so its reads and writes
		// participate in the cluster; the coordinator reaches the same streams
		// through the shared routing client.
		node, err := newWorkerNode(ctx, wn.client, id, c.cfg.localSlots(), c.cfg.JobTimeout, c.cfg.commitInterval(), c.log)
		if err != nil {
			wn.close()
			return nil, closePartial(ctx, out, err)
		}
		node.p2p = true
		node.preemptAfter = c.cfg.PreemptAfter
		w, err := c.connect(id, client, false)
		if err != nil {
			wn.close()
			return nil, closePartial(ctx, out, err)
		}
		w.node = node
		w.p2p = wn

		w.wg.Go(func() {
			if err := node.run(w.ctx); err != nil && w.ctx.Err() == nil && !node.leaving.Load() {
				c.log.Error("wings: p2p worker stopped", "worker", id, "err", err)
			}
		})

		out = append(out, w)
	}
	return out, nil
}

// launchP2PLocal runs each worker as a child copy of this binary that brings up
// its own node of the replicated cluster, joining the coordinator, so the
// cluster's stream data lives across real processes rather than one address
// space. The coordinator reaches every worker's streams through its own routing
// client, as with in-process p2p.
func (c *Cluster) launchP2PLocal(ctx context.Context, n int) ([]*workerConn, error) {
	// Brings up the coordinator's own node, whose peer address the children join.
	if _, err := c.sharedClient(); err != nil {
		return nil, err
	}
	exe, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("wings: locate this executable: %w", err)
	}

	var out []*workerConn
	for range n {
		id := c.workerID("p2p-local")
		w, err := c.spawnLocalP2P(ctx, exe, id, filepath.Join(c.dir, id))
		if err != nil {
			return nil, closePartial(ctx, out, err)
		}
		out = append(out, w)
	}
	return out, nil
}

// spawnLocalP2P starts a worker child that joins the replicated cluster and
// holds replicas. Its streams are cluster streams the coordinator reaches
// through its routing client, so — as in shared-broker mode — there is nothing
// to dial or copy from the child directly.
func (c *Cluster) spawnLocalP2P(ctx context.Context, exe, id, dir string) (*workerConn, error) {
	cmd := exec.Command(exe)
	cmd.Env = append(os.Environ(), p2pWorkerEnv(id, dir, c.p2p.peerAddr, c.cfg.P2P.ReplicationFactor,
		c.cfg.localSlots(), c.cfg.JobTimeout, c.cfg.commitInterval(), c.overlayControl, c.overlayAuthKey)...)
	cmd.Env = c.withPreemptEnv(cmd.Env)
	cmd.Stderr = os.Stderr

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("wings: worker %s stdout: %w", id, err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("wings: start worker %s: %w", id, err)
	}

	// The child announces readiness once its node has joined and declared its
	// streams cluster-wide; the coordinator then opens them through routing.
	if _, err := awaitReady(ctx, stdout, id); err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return nil, err
	}

	client, err := c.sharedClient()
	if err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return nil, err
	}
	// ownsClient false: the routing client belongs to the coordinator's node.
	w, err := c.connect(id, client, false)
	if err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return nil, err
	}
	w.proc = cmd.Process
	w.dir = dir
	w.exited = make(chan struct{})
	go func() {
		_, _ = cmd.Process.Wait()
		close(w.exited)
	}()

	c.log.Info("wings: local p2p worker started", "worker", id, "pid", cmd.Process.Pid)
	return w, nil
}

// launchLocalProcess runs each worker as a child copy of this binary — no
// cross-compilation, which is what makes this the cheap way to test the process
// boundary.
func (c *Cluster) launchLocalProcess(ctx context.Context, n int) ([]*workerConn, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("wings: locate this executable: %w", err)
	}

	// Shared-broker mode: the children write into the coordinator's engine, which
	// it serves on loopback, so there is no per-worker broker to copy from.
	var broker string
	if c.cfg.LocalSharedBroker {
		if broker, err = c.serveEngine(); err != nil {
			return nil, err
		}
	}

	var out []*workerConn
	for range n {
		id := c.workerID("local")
		var w *workerConn
		if c.cfg.LocalSharedBroker {
			w, err = c.spawnLocalShared(ctx, exe, id, broker)
		} else {
			w, err = c.spawnLocal(ctx, exe, id, filepath.Join(c.dir, id))
		}
		if err != nil {
			return nil, closePartial(ctx, out, err)
		}
		out = append(out, w)
	}
	return out, nil
}

// spawnLocalShared starts a worker child that dials the coordinator's engine
// rather than running its own broker. Its streams live in the shared engine, so
// the coordinator reaches them through its own client — as for an in-process
// worker — and copies nothing.
func (c *Cluster) spawnLocalShared(ctx context.Context, exe, id, broker string) (*workerConn, error) {
	cmd := exec.Command(exe)
	cmd.Env = append(os.Environ(), sharedWorkerEnv(id, broker, c.cfg.localSlots(), c.cfg.JobTimeout, c.cfg.commitInterval())...)
	cmd.Env = c.withPreemptEnv(cmd.Env)
	cmd.Stderr = os.Stderr

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("wings: worker %s stdout: %w", id, err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("wings: start worker %s: %w", id, err)
	}

	// The child announces readiness once it has dialed the engine; the address it
	// reports is the engine's, which the coordinator already has.
	if _, err := awaitReady(ctx, stdout, id); err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return nil, err
	}

	client, err := c.sharedClient()
	if err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return nil, err
	}
	// ownsClient false: the engine outlives any one worker.
	w, err := c.connect(id, client, false)
	if err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return nil, err
	}
	w.proc = cmd.Process
	w.exited = make(chan struct{})
	go func() {
		_, _ = cmd.Process.Wait()
		close(w.exited)
	}()

	c.log.Info("wings: local shared-broker worker started", "worker", id, "pid", cmd.Process.Pid)
	return w, nil
}

func (c *Cluster) spawnLocal(ctx context.Context, exe, id, dir string) (*workerConn, error) {
	cmd := exec.Command(exe)
	cmd.Env = append(os.Environ(), workerEnv(id, "127.0.0.1:0", dir, c.cfg.localSlots(), c.cfg.JobTimeout, c.cfg.commitInterval())...)
	cmd.Env = c.withPreemptEnv(cmd.Env)
	cmd.Stderr = os.Stderr

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("wings: worker %s stdout: %w", id, err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("wings: start worker %s: %w", id, err)
	}

	addr, err := awaitReady(ctx, stdout, id)
	if err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return nil, err
	}

	pulled := c.newPullMeter()
	backend, err := dialWorker(addr, grpc.WithStatsHandler(pulled))
	if err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return nil, fmt.Errorf("wings: dial worker %s at %s: %w", id, addr, err)
	}

	w, err := c.connectBackend(id, backend, pulled)
	if err != nil {
		_ = backend.Close()
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return nil, err
	}
	w.proc = cmd.Process
	w.dir = dir
	w.exited = make(chan struct{})
	// One owner for Wait, so the tail can ask whether this worker is gone.
	go func() {
		_, _ = cmd.Process.Wait()
		close(w.exited)
	}()

	c.log.Info("wings: local worker started", "worker", id, "addr", addr, "pid", cmd.Process.Pid)
	return w, nil
}

// workerEnv is the whole coordinator-to-worker contract, carried explicitly
// because a worker process shares nothing with the Config that set it.
// withPreemptEnv adds WINGS_PREEMPT_AFTER to a spawned worker's environment when
// preemption is configured, so a worker process time-slices like an in-process one.
func (c *Cluster) withPreemptEnv(env []string) []string {
	if c.cfg.PreemptAfter > 0 {
		env = append(env, envPreemptAfter+"="+c.cfg.PreemptAfter.String())
	}
	return env
}

func workerEnv(id, listen, dir string, concurrency int, jobTimeout, commitInterval time.Duration) []string {
	env := []string{
		envMode + "=" + modeWorker,
		envWorkerID + "=" + id,
		envListen + "=" + listen,
		envDir + "=" + dir,
		envCompression + "=" + strconv.Itoa(int(streamCompression)),
		envLogLevel + "=" + strconv.Itoa(int(logLevel)),
		envLogBytes + "=" + strconv.FormatInt(logBudgetBytes, 10),
	}
	if concurrency > 0 {
		env = append(env, envConcurrency+"="+strconv.Itoa(concurrency))
	}
	if jobTimeout > 0 {
		env = append(env, envJobTimeout+"="+jobTimeout.String())
	}
	if commitInterval > 0 {
		env = append(env, envCommitInterval+"="+commitInterval.String())
	}
	return env
}

// sharedWorkerEnv is workerEnv for a worker that dials the coordinator's engine
// at broker instead of running its own, so it is given no dir or listen address.
func sharedWorkerEnv(id, broker string, concurrency int, jobTimeout, commitInterval time.Duration) []string {
	env := []string{
		envMode + "=" + modeWorker,
		envWorkerID + "=" + id,
		envBroker + "=" + broker,
		envCompression + "=" + strconv.Itoa(int(streamCompression)),
		envLogLevel + "=" + strconv.Itoa(int(logLevel)),
		envLogBytes + "=" + strconv.FormatInt(logBudgetBytes, 10),
	}
	if concurrency > 0 {
		env = append(env, envConcurrency+"="+strconv.Itoa(concurrency))
	}
	if jobTimeout > 0 {
		env = append(env, envJobTimeout+"="+jobTimeout.String())
	}
	if commitInterval > 0 {
		env = append(env, envCommitInterval+"="+commitInterval.String())
	}
	return env
}

// p2pWorkerEnv is workerEnv for a worker that runs its own node of the p2p
// cluster: it is given the coordinator's peer address to join and the
// replication factor, and a dir for its own replicas, rather than a broker to
// dial or serve.
func p2pWorkerEnv(id, dir, join string, rf, concurrency int, jobTimeout, commitInterval time.Duration, overlayControl, overlayAuthKey string) []string {
	env := []string{
		envMode + "=" + modeWorker,
		envWorkerID + "=" + id,
		envDir + "=" + dir,
		envP2PJoin + "=" + join,
		envCompression + "=" + strconv.Itoa(int(streamCompression)),
		envLogLevel + "=" + strconv.Itoa(int(logLevel)),
		envLogBytes + "=" + strconv.FormatInt(logBudgetBytes, 10),
	}
	if rf > 0 {
		env = append(env, envP2PRF+"="+strconv.Itoa(rf))
	}
	if overlayControl != "" {
		env = append(env, envP2POverlayControl+"="+overlayControl, envP2POverlayAuthKey+"="+overlayAuthKey)
	}
	if concurrency > 0 {
		env = append(env, envConcurrency+"="+strconv.Itoa(concurrency))
	}
	if jobTimeout > 0 {
		env = append(env, envJobTimeout+"="+jobTimeout.String())
	}
	if commitInterval > 0 {
		env = append(env, envCommitInterval+"="+commitInterval.String())
	}
	return env
}

// awaitReady reads the worker's announced address off its stdout, then keeps
// draining stdout so the child never blocks on a full pipe.
func awaitReady(ctx context.Context, stdout io.ReadCloser, id string) (string, error) {
	type result struct {
		addr string
		err  error
	}
	ch := make(chan result, 1)
	scanner := bufio.NewScanner(stdout)

	go func() {
		for scanner.Scan() {
			line := scanner.Text()
			if addr, ok := strings.CutPrefix(line, readyPrefix); ok {
				ch <- result{addr: strings.TrimSpace(addr)}
				go func() { _, _ = io.Copy(io.Discard, stdout) }()
				return
			}
			fmt.Fprintf(os.Stdout, "[%s] %s\n", id, line)
		}
		err := scanner.Err()
		if err == nil {
			err = errors.New("worker exited before announcing its address")
		}
		ch <- result{err: err}
	}()

	timer := time.NewTimer(readyTimeout)
	defer timer.Stop()

	select {
	case r := <-ch:
		if r.err != nil {
			return "", fmt.Errorf("wings: worker %s: %w", id, r.err)
		}
		return r.addr, nil
	case <-timer.C:
		return "", fmt.Errorf("wings: worker %s did not become ready within %s", id, readyTimeout)
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// closePartial releases workers already brought up when a later one fails, so a
// half-built cluster never leaks a process or machine.
func closePartial(ctx context.Context, ws []*workerConn, cause error) error {
	for _, w := range ws {
		_ = w.close(ctx)
	}
	return cause
}

// launchRemote is implemented in remote.go.
