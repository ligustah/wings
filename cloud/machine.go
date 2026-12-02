package cloud

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"strings"
	"sync"

	"github.com/ligustah/wings"
	"github.com/ligustah/wings/internal/sshx"
	"golang.org/x/crypto/ssh"
)

type sshSigner = ssh.Signer

// conn is the SSH session a machine is driven through.
type conn interface {
	Upload(ctx context.Context, src io.Reader, size int64, remotePath string) error
	Run(ctx context.Context, cmd string) (string, error)
	Start(ctx context.Context, cmd string, env map[string]string, logPath string) error
	Forward(ctx context.Context, remotePort int) (string, error)
	Close() error
}

func dialSSH(ctx context.Context, addr string, a Access, key sshSigner, opts Options) (conn, error) {
	return sshx.Dial(ctx, sshx.Config{Addr: addr, User: a.User, Signer: key, HostKey: opts.HostKey})
}

// access mints a keypair for one provision, so wings never needs a long-lived
// private key and its credential dies with the cluster.
func (e *entry) access() (sshSigner, Access, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, Access{}, fmt.Errorf("wings: generate ssh key: %w", err)
	}
	signer, err := ssh.NewSignerFromKey(priv)
	if err != nil {
		return nil, Access{}, fmt.Errorf("wings: ssh signer: %w", err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		return nil, Access{}, fmt.Errorf("wings: ssh public key: %w", err)
	}
	line := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub))) + " wings"
	return signer, Access{User: e.s.opts.User, AuthorizedKey: line}, nil
}

// stopCommand powers a machine off from inside it; a stopped machine bills only
// for its disk until the coordinator's next Start deletes it.
const stopCommand = "sudo -n shutdown -h now"

// workerLog is where Start sends the worker's output.
const workerLog = "/tmp/wings-worker.log"

// machine is one [Instance], driven over SSH.
type machine struct {
	lease string
	inst  Instance
	e     *entry
	ssh   conn
	log   *slog.Logger

	once sync.Once
	err  error
}

var (
	_ wings.Runner       = (*machine)(nil)
	_ wings.WorkerLogger = (*machine)(nil)
	_ wings.Prober       = (*machine)(nil)
	_ wings.Platformed   = (*machine)(nil)
	_ wings.Priced       = (*machine)(nil)
)

func (m *machine) connect(ctx context.Context, key sshSigner, a Access, msg, failure string) error {
	ctx, cancel := context.WithTimeout(ctx, m.e.s.opts.BootTimeout)
	defer cancel()
	m.log.Debug(msg, "ip", m.inst.Addr())
	c, err := m.e.s.dial(ctx, m.inst.Addr(), a, key, m.e.s.opts)
	if err != nil {
		return fmt.Errorf("%s: %w", failure, err)
	}
	m.ssh = c
	return nil
}

// ID is the lease the coordinator recorded before the machine existed.
func (m *machine) ID() string { return m.lease }

func (m *machine) Upload(ctx context.Context, src io.Reader, size int64, remotePath string) error {
	return m.ssh.Upload(ctx, src, size, remotePath)
}

func (m *machine) Start(ctx context.Context, cmd string, env map[string]string) error {
	full := map[string]string{wings.StopMachineEnv: stopCommand}
	if check := m.e.o.PreemptionCheck(); check != "" {
		full[wings.PreemptionCheckEnv] = check
	}
	maps.Copy(full, env)
	return m.ssh.Start(ctx, cmd, full, workerLog)
}

func (m *machine) WorkerLog(ctx context.Context, lines int) (string, error) {
	return m.ssh.Run(ctx, fmt.Sprintf("tail -n %d %s", lines, workerLog))
}

func (m *machine) Run(ctx context.Context, cmd string) (string, error) { return m.ssh.Run(ctx, cmd) }

func (m *machine) Forward(ctx context.Context, remotePort int) (string, error) {
	return m.ssh.Forward(ctx, remotePort)
}

// Alive asks the cloud whether the machine still runs, so a lost worker is
// given up on in seconds rather than at the reconnect timeout.
func (m *machine) Alive(ctx context.Context) (bool, error) { return m.inst.Alive(ctx) }

// Platform implements [wings.Platformed].
func (m *machine) Platform() string { return m.e.o.Platform() }

// HourlyPrice implements [wings.Priced]: the price now, read again once it has
// run out.
func (m *machine) HourlyPrice() float64 {
	m.e.refreshPrice(context.Background())
	return m.e.price().PerHour
}

// Close deletes the machine. Idempotent, because both a failed bring-up and a
// normal Stop reach it.
func (m *machine) Close(ctx context.Context) error {
	m.once.Do(func() {
		if m.ssh != nil {
			_ = m.ssh.Close()
		}
		m.log.Info("wings: deleting instance")
		if err := m.inst.Delete(ctx); err != nil {
			m.err = fmt.Errorf("wings: delete instance %s: %w", m.inst.Name(), err)
		}
	})
	return m.err
}
