package wings

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/ligustah/durable_streams/dsclient"
	"github.com/ligustah/wings/flow"
)

// mirrorPrefix is where a worker's results are copied on the coordinator's own streams.
const mirrorPrefix = "wings.mirror.results."

func mirrorStreamFor(workerID string) string { return mirrorPrefix + workerID }

// mirroredResult is one result plus its offset in the worker's stream. The
// source offset is carried in the record because a mirror stream's own length is
// not a resumable position — its tail includes in-flight and aborted transactions.
type mirroredResult struct {
	Source int64          `json:"source"`
	Result resultEnvelope `json:"result"`
	Worker string         `json:"worker,omitempty"`
}

// mirror copies one worker's results onto the coordinator's own streams as they
// are read, so a restarted coordinator has an offset to resume the worker from
// and the results its predecessor already saw (see recover.go). Store-and-forward,
// not the engine's raft replication, because it must tolerate the link being down
// and wings' workers are neither few nor stable.
type mirror struct {
	stream *dsclient.Stream[mirroredResult]
	worker string

	// next is the source offset to read from, recovered from the stream on attach.
	next int64
	// end is at or before the offset the next result lands at on the mirror.
	end atomic.Int64
}

// openMirror attaches to a worker's mirror stream and works out where to resume.
func (c *Cluster) openMirror(ctx context.Context, workerID string) (*mirror, error) {
	client, err := c.sharedClient()
	if err != nil {
		return nil, err
	}
	name := mirrorStreamFor(workerID)

	ok, err := flow.StreamExists(ctx, client, name)
	if err != nil {
		return nil, fmt.Errorf("wings: check %s: %w", name, err)
	}
	if !ok {
		if err := createStream(ctx, client, name); err != nil {
			return nil, fmt.Errorf("wings: create %s: %w", name, err)
		}
	}
	stream, err := client.OpenStream[mirroredResult](name)
	if err != nil {
		return nil, fmt.Errorf("wings: open %s: %w", name, err)
	}

	m := &mirror{stream: stream, worker: workerID}
	if m.next, err = m.resume(ctx); err != nil {
		return nil, err
	}
	return m, nil
}

// resume finds the source offset to continue from in the mirror's last
// records, reading back from its end: results are mirrored in source order.
func (m *mirror) resume(ctx context.Context) (int64, error) {
	info, err := patiently(ctx, unavailable, func() (dsclient.StreamInfo, error) { return m.stream.Info(ctx) })
	if err != nil {
		return 0, fmt.Errorf("wings: read %s: %w", m.stream.Name(), err)
	}
	for end := info.Newest; end >= info.Oldest; end -= recordBatch {
		from := max(info.Oldest, end-recordBatch+1)
		recs, err := patiently(ctx, unavailable, func() ([]dsclient.OffsetRecord[mirroredResult], error) {
			return m.stream.Read(ctx, from, int(end-from+1))
		})
		if err != nil {
			return 0, fmt.Errorf("wings: read %s at %d: %w", m.stream.Name(), from, err)
		}
		if len(recs) > 0 {
			var next int64
			for _, r := range recs {
				next = max(next, r.Record.Source+1)
				m.end.Store(max(m.end.Load(), r.Offset+1))
			}
			return next, nil
		}
	}
	return 0, nil
}

// append records one result and advances the resume point. Called before the
// result is delivered, so a result a caller saw is always one that was written
// down — the other order would leave recovery seeing a delivered job as outstanding.
func (m *mirror) append(ctx context.Context, source int64, res resultEnvelope) error {
	offs, err := patiently(ctx, turnedAway, func() ([]int64, error) {
		return m.stream.Append(ctx, []mirroredResult{{Source: source, Result: res, Worker: m.worker}})
	})
	if err != nil {
		return fmt.Errorf("wings: mirror result %s from %s: %w", res.ID, m.worker, err)
	}
	m.next = source + 1
	if len(offs) > 0 {
		m.end.Store(offs[len(offs)-1] + 1)
	}
	return nil
}
