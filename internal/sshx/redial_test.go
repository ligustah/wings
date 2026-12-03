package sshx

import (
	"bufio"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"
)

// sshServer is an SSH server that forwards direct-tcpip channels, and can drop
// every connection it holds, as a network change on the client's side does.
type sshServer struct {
	addr string

	mu    sync.Mutex
	conns []net.Conn
}

func newSSHServer(t *testing.T) *sshServer {
	t.Helper()
	_, hostKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(hostKey)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &ssh.ServerConfig{PublicKeyCallback: func(ssh.ConnMetadata, ssh.PublicKey) (*ssh.Permissions, error) { return nil, nil }}
	cfg.AddHostKey(signer)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lis.Close() })
	s := &sshServer{addr: lis.Addr().String()}
	go func() {
		for {
			nc, err := lis.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns = append(s.conns, nc)
			s.mu.Unlock()
			go s.serve(nc, cfg)
		}
	}()
	t.Cleanup(s.drop)
	return s
}

func (s *sshServer) serve(nc net.Conn, cfg *ssh.ServerConfig) {
	_, chans, reqs, err := ssh.NewServerConn(nc, cfg)
	if err != nil {
		return
	}
	go func() {
		for r := range reqs {
			if r.WantReply {
				_ = r.Reply(false, nil)
			}
		}
	}()
	for nch := range chans {
		var to struct {
			Host       string
			Port       uint32
			OriginHost string
			OriginPort uint32
		}
		if nch.ChannelType() != "direct-tcpip" || ssh.Unmarshal(nch.ExtraData(), &to) != nil {
			_ = nch.Reject(ssh.UnknownChannelType, "only direct-tcpip")
			continue
		}
		target, err := net.Dial("tcp", net.JoinHostPort(to.Host, fmt.Sprint(to.Port)))
		if err != nil {
			_ = nch.Reject(ssh.ConnectionFailed, err.Error())
			continue
		}
		ch, chReqs, err := nch.Accept()
		if err != nil {
			target.Close()
			continue
		}
		go ssh.DiscardRequests(chReqs)
		go func() {
			defer ch.Close()
			defer target.Close()
			go func() { _, _ = io.Copy(target, ch) }()
			_, _ = io.Copy(ch, target)
		}()
	}
}

// drop closes every connection the server holds.
func (s *sshServer) drop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		_ = c.Close()
	}
	s.conns = nil
}

// echoServer answers each line it is sent with the same line.
func echoServer(t *testing.T) int {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lis.Close() })
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			go func() { defer c.Close(); _, _ = io.Copy(c, c) }()
		}
	}()
	return lis.Addr().(*net.TCPAddr).Port
}

// echoes reports whether a line sent to addr comes back.
func echoes(addr string) bool {
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return false
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(time.Second))
	if _, err := fmt.Fprintln(c, "ping"); err != nil {
		return false
	}
	line, err := bufio.NewReader(c).ReadString('\n')
	return err == nil && line == "ping\n"
}

// THE POINT: a tunnel outlives its SSH connection: a network change that cuts
// the connection leaves the tunnel's local address working again once the
// machine is dialed anew, so what reaches a worker through it reconnects.
func TestATunnelOutlivesItsConnection(t *testing.T) {
	srv := newSSHServer(t)
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(key)
	if err != nil {
		t.Fatal(err)
	}
	c, err := Dial(t.Context(), Config{Addr: srv.addr, User: "wings", Signer: signer})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	local, err := c.Forward(t.Context(), echoServer(t))
	if err != nil {
		t.Fatal(err)
	}
	if !echoes(local) {
		t.Fatal("the tunnel never worked")
	}

	srv.drop()
	deadline := time.Now().Add(15 * time.Second)
	for !echoes(local) {
		if time.Now().After(deadline) {
			t.Fatal("the tunnel never worked again after its connection was cut")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if _, err := c.Run(t.Context(), "true"); err == nil {
		t.Fatal("the test server ran a command; it serves only tunnels")
	}
}

// freezer relays TCP to target, and can freeze the connections it holds — still
// open, but carrying nothing either way, as a network change can leave them.
type freezer struct {
	addr string

	mu     sync.Mutex
	frozen []chan struct{}
}

func newFreezer(t *testing.T, target string) *freezer {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lis.Close() })
	f := &freezer{addr: lis.Addr().String()}
	go func() {
		for {
			in, err := lis.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", target)
			if err != nil {
				in.Close()
				continue
			}
			stop := make(chan struct{})
			f.mu.Lock()
			f.frozen = append(f.frozen, stop)
			f.mu.Unlock()
			relay := func(dst, src net.Conn) {
				buf := make([]byte, 32<<10)
				for {
					n, err := src.Read(buf)
					select {
					case <-stop:
						return
					default:
					}
					if err != nil {
						dst.Close()
						return
					}
					if _, err := dst.Write(buf[:n]); err != nil {
						return
					}
				}
			}
			go relay(out, in)
			go relay(in, out)
			t.Cleanup(func() { in.Close(); out.Close() })
		}
	}()
	return f
}

// freeze stops every connection the freezer holds from carrying anything.
func (f *freezer) freeze() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, stop := range f.frozen {
		close(stop)
	}
	f.frozen = nil
}

// THE POINT: a connection a network change leaves open but silent is noticed by
// its keepalive and dialed again, rather than holding the tunnel dead forever.
func TestASilentConnectionIsDialedAgain(t *testing.T) {
	defer func(every, wait time.Duration) { keepAliveEvery, keepAliveWait = every, wait }(keepAliveEvery, keepAliveWait)
	keepAliveEvery, keepAliveWait = 200*time.Millisecond, 500*time.Millisecond

	srv := newSSHServer(t)
	path := newFreezer(t, srv.addr)
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(key)
	if err != nil {
		t.Fatal(err)
	}
	c, err := Dial(t.Context(), Config{Addr: path.addr, User: "wings", Signer: signer})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	local, err := c.Forward(t.Context(), echoServer(t))
	if err != nil {
		t.Fatal(err)
	}
	if !echoes(local) {
		t.Fatal("the tunnel never worked")
	}

	path.freeze()
	deadline := time.Now().Add(15 * time.Second)
	for !echoes(local) {
		if time.Now().After(deadline) {
			t.Fatal("the tunnel never worked again after its connection went silent")
		}
		time.Sleep(100 * time.Millisecond)
	}
}
