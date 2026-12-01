package wings

import (
	"context"
	"testing"
	"time"

	"github.com/ligustah/durable_streams/broker/daemon"
	"github.com/ligustah/durable_streams/dsclient"
)

// THE POINT: a stream a three-copy cluster creates is agreed with a floor of
// two in-sync copies, so the engine refuses to acknowledge a write on one copy
// while a second is still assigned, rather than leaving it to a later loss.
func TestAThreeCopyClusterAgreesAFloorOfTwoOnItsStreams(t *testing.T) {
	if testing.Short() {
		t.Skip("multi-node cluster")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const (
		rf        = 3
		reconcile = 150 * time.Millisecond
	)
	coord, err := startP2PNode(ctx, p2pNodeConfig{
		id: "coordinator", dir: t.TempDir(), bootstrap: true,
		replicationFactor: rf, reconcile: reconcile, log: quietP2PLogger(),
	})
	if err != nil {
		t.Fatalf("start coordinator: %v", err)
	}
	defer coord.close()
	for _, id := range []string{"data-1", "data-2"} {
		defer bringUpDataNode(ctx, t, id, coord.peerAddr, rf, reconcile).close()
	}
	if err := coord.awaitReady(ctx); err != nil {
		t.Fatalf("await ready: %v", err)
	}
	waitFor(t, "three brokers registered", func() bool {
		return len(coord.node.Registry().Unfenced()) == 3
	})

	const name = "wings.floor"
	if err := retryUnanswered(ctx, func() error {
		return coord.client.CreateStream(ctx, name, &dsclient.StreamConfig{Partitions: 1})
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	st, err := coord.client.OpenStream[string](name)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := patiently(ctx, turnedAway, func() ([]int64, error) { return st.Append(ctx, []string{"v"}) }); err != nil {
		t.Fatalf("append: %v", err)
	}
	rec, ok := coord.node.Registry().Stream(name)
	if !ok {
		t.Fatal("the stream has no agreed record")
	}
	floor, stated, err := daemon.AgreedMinInSyncReplicas(rec.GetConfig())
	if err != nil || !stated || floor != 2 {
		t.Fatalf("agreed floor = %d (stated %v, err %v), want 2", floor, stated, err)
	}
}
