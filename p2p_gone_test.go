package wings

import (
	"context"
	"testing"
	"time"
)

// THE POINT: nodes a dead coordinator left in the cluster with nothing behind
// them — its in-process workers, which died with it — are removed once they
// stop answering, not left members the cluster dials for good.
func TestAP2PNodeLeftWithNothingBehindItIsRemoved(t *testing.T) {
	cfg := Config{Target: InProcess(), Workers: 2, Dir: t.TempDir(), P2P: &P2P{ReplicationFactor: 2}, Logger: quietP2PLogger()}
	first, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	var old []string
	var nodes []*p2pNode
	for _, w := range first.fleet() {
		old = append(old, w.id)
		nodes = append(nodes, w.p2p)
	}
	abandon(t, first)
	// They died with the coordinator.
	for _, n := range nodes {
		n.close()
	}

	second, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer second.Stop(context.Background())
	var left []string
	if !eventually(t, 90*time.Second, func() bool {
		members := map[string]bool{}
		for _, b := range second.p2p.node.Registry().Brokers() {
			members[string(b.ID)] = true
		}
		left = left[:0]
		for _, id := range old {
			if members[id] {
				left = append(left, id)
			}
		}
		return len(left) == 0
	}) {
		t.Fatalf("nodes of the dead coordinator's workers still members: %v", left)
	}
}
