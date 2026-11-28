package wings

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"time"

	"github.com/ligustah/durable_streams/broker/cluster"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"tailscale.com/tsnet"
)

// startOverlayNode brings a userspace Tailscale node up and enrolled in the
// control server at control using the pre-auth key, its state under dir. The
// node is reachable only through the overlay, so a broker served on it and the
// peers that dial it cross NATs over the tailnet rather than the host network.
//
// An ephemeral node logs out when it closes, so the control server forgets it
// and its next start gets a new tailnet address. A node whose address is
// recorded in durable cluster state that outlives the process, like the
// coordinator's, must not be ephemeral, or a restart over the same dir dials an
// address nobody holds any more.
func startOverlayNode(ctx context.Context, dir, control, authKey, host string, ephemeral bool) (*tsnet.Server, error) {
	quiet := func(string, ...any) {}
	s := &tsnet.Server{
		Dir:        dir,
		Hostname:   host,
		ControlURL: control,
		AuthKey:    authKey,
		Ephemeral:  ephemeral,
		Logf:       quiet,
		UserLogf:   quiet,
	}
	if _, err := s.Up(ctx); err != nil {
		_ = s.Close()
		return nil, fmt.Errorf("wings: join overlay as %s: %w", host, err)
	}
	return s, nil
}

// overlayWiring is everything startP2PNode needs to serve and dial over an
// overlay node: the broker and raft listeners bind the tailnet, the peer and
// raft dialers reach it, and the addresses advertise the node's own tailnet
// address (concrete, since a wildcard would advertise a host peers cannot dial
// back). Peer and raft each get their own listener on the node, at their own
// port.
type overlayWiring struct {
	listen     p2pListen
	peerDial   []grpc.DialOption
	clientDial []grpc.DialOption
	peerAddr   string
	raftListen p2pListen
	raftDial   cluster.DialFunc
	raftAddr   string
}

// The ports a node's broker and raft serve on over the overlay. Fixed, since the
// node owns its tailnet address outright, so nothing else can hold them; and they
// must come back the same across a restart because raft names a member by its
// address. These are the first two tsnet allocated when wings listened on :0,
// so a data directory from then still resumes.
const (
	overlayPeerPort = 10002
	overlayRaftPort = 10003
)

// overlayHooks derives the wiring from an up overlay node.
func overlayHooks(s *tsnet.Server) (overlayWiring, error) {
	ip4, _ := s.TailscaleIPs()
	if !ip4.IsValid() {
		return overlayWiring{}, fmt.Errorf("wings: overlay node has no tailnet address")
	}
	listen := func(_ context.Context, addr string) (net.Listener, error) {
		return s.Listen("tcp", addr)
	}
	dial := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(dctx context.Context, a string) (net.Conn, error) {
			return s.Dial(dctx, "tcp", a)
		}),
	}
	return overlayWiring{
		listen:     listen,
		peerDial:   dial,
		clientDial: dial,
		peerAddr:   netip.AddrPortFrom(ip4, overlayPeerPort).String(),
		raftListen: listen,
		raftDial: func(a string, timeout time.Duration) (net.Conn, error) {
			dctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			return s.Dial(dctx, "tcp", a)
		},
		raftAddr: netip.AddrPortFrom(ip4, overlayRaftPort).String(),
	}, nil
}
