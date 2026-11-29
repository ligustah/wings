package wings

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/ligustah/durable_streams/dsclient"
	"github.com/ligustah/wings/flow"
)

// statePrefix names the coordinator's key-compacted state streams: each keeps
// the latest record per key, and a settled key is a tombstone.
const statePrefix = "wings.state."

// jobStateStream holds every open job's state by job id, so any coordinator can
// take the jobs over from it alone.
const jobStateStream = statePrefix + "jobs"

// jobRecord is one open job as the coordinator last left it: everything needed
// to wait on it, place it, or resume it, payload included.
type jobRecord struct {
	Job    jobEnvelope `json:"job"`
	Origin flow.Origin `json:"origin"`
	// Worker is where the current attempt was sent; empty while the job is held
	// or yielded. Ran is where each attempt was sent.
	Worker string         `json:"worker,omitempty"`
	Ran    map[int]string `json:"ran,omitempty"`
	Placed bool           `json:"placed,omitempty"`
	Yield  *yieldEnvelope `json:"yield,omitempty"`
	// ConsumeBase is the channel's consumed count when a send yielded.
	ConsumeBase uint64 `json:"consumeBase,omitempty"`
	InfraMoves  int    `json:"infraMoves,omitempty"`
	Settled     bool   `json:"settled,omitempty"`
}

func jobStateKey(r jobRecord) []byte { return []byte(r.Job.ID) }
func jobStateGone(r jobRecord) bool  { return r.Settled }
func ranIDs(ran map[int]*workerConn) map[int]string {
	out := make(map[int]string, len(ran))
	for a, w := range ran {
		if w != nil {
			out[a] = w.id
		}
	}
	return out
}

// recordLocked is p as a jobRecord. Call with Cluster.mu held.
func (p *pendingJob) recordLocked() jobRecord {
	return jobRecord{
		Job: p.job, Origin: p.origin, Worker: workerID(p.worker), Ran: ranIDs(p.ran),
		Placed: p.placed, Yield: p.yield, ConsumeBase: p.consumeBase, InfraMoves: p.infraMoves,
	}
}

// jobStore writes job records in the order they are queued, batching whatever
// queued meanwhile into one append. A caller about to act on a job — send it to
// a worker — waits for its record first, so no worker runs a job the stream
// does not know of.
type jobStore struct {
	stream *dsclient.Stream[jobRecord]
	log    *slog.Logger
	// inherited says the stream was there before this coordinator, so it, not
	// the journal, is what the jobs left outstanding are read from.
	inherited bool

	mu     sync.Mutex
	queue  []jobWrite
	wake   chan struct{}
	closed bool
	done   chan struct{}
}

// jobStoreAppend bounds one append of job records, so a cluster that cannot
// take the write (a replica it waits on is gone) holds nobody up for long.
const jobStoreAppend = 10 * time.Second

type jobWrite struct {
	rec  jobRecord
	done chan error
}

// openJobStore declares the compacted stream and starts the writer.
func openJobStore(ctx context.Context, client *dsclient.Client, log *slog.Logger) (*jobStore, error) {
	ok, err := flow.StreamExists(ctx, client, jobStateStream)
	if err != nil {
		return nil, fmt.Errorf("wings: check %s: %w", jobStateStream, err)
	}
	if !ok {
		cfg := streamConfig()
		cfg.Compact = true
		if err := retryUnanswered(ctx, func() error { return client.CreateStream(ctx, jobStateStream, cfg) }); err != nil {
			return nil, fmt.Errorf("wings: create %s: %w", jobStateStream, err)
		}
	}
	s, err := client.OpenStream[jobRecord](jobStateStream, dsclient.WithKey(jobStateKey), dsclient.WithTombstone(jobStateGone))
	if err != nil {
		return nil, fmt.Errorf("wings: open %s: %w", jobStateStream, err)
	}
	j := &jobStore{stream: s, log: log, inherited: ok, wake: make(chan struct{}, 1), done: make(chan struct{})}
	go j.write()
	return j, nil
}

// put queues rec and returns what its write reports, once it has been tried.
// Safe on a nil jobStore and after close. Never blocks: callers hold Cluster.mu,
// which is what orders a job's records.
func (j *jobStore) put(rec jobRecord) <-chan error {
	done := make(chan error, 1)
	if j == nil {
		done <- nil
		return done
	}
	j.mu.Lock()
	if j.closed {
		j.mu.Unlock()
		done <- nil
		return done
	}
	j.queue = append(j.queue, jobWrite{rec: rec, done: done})
	j.mu.Unlock()
	select {
	case j.wake <- struct{}{}:
	default:
	}
	return done
}

// flush waits until everything queued so far has been tried.
func (j *jobStore) flush() {
	if j != nil {
		<-j.put(jobRecord{})
	}
}

// settle queues a job's tombstone.
func (j *jobStore) settle(id string) {
	j.put(jobRecord{Job: jobEnvelope{ID: id}, Settled: true})
}

func (j *jobStore) write() {
	defer close(j.done)
	for {
		j.mu.Lock()
		batch := j.queue
		j.queue = nil
		closed := j.closed
		j.mu.Unlock()
		if len(batch) == 0 {
			if closed {
				return
			}
			<-j.wake
			continue
		}
		var recs []jobRecord
		for _, w := range batch {
			if w.rec.Job.ID != "" {
				recs = append(recs, w.rec)
			}
		}
		if len(recs) == 0 {
			for _, w := range batch {
				w.done <- nil
			}
			continue
		}
		_, err := patiently(context.Background(), unavailable, func() ([]int64, error) {
			ctx, cancel := context.WithTimeout(context.Background(), jobStoreAppend)
			defer cancel()
			return j.stream.Append(ctx, recs)
		})
		if err != nil {
			j.log.Error("wings: could not record the state of jobs; a coordinator taking over may not find them",
				"jobs", len(recs), "err", err)
		}
		for _, w := range batch {
			w.done <- err
		}
	}
}

// close writes what is queued and stops the writer.
func (j *jobStore) close() {
	if j == nil {
		return
	}
	j.mu.Lock()
	j.closed = true
	j.mu.Unlock()
	select {
	case j.wake <- struct{}{}:
	default:
	}
	<-j.done
}

// outstanding reads every job not settled, by the latest record of each.
func (j *jobStore) outstanding(ctx context.Context) ([]jobRecord, error) {
	latest := map[string]jobRecord{}
	var order []string
	for from := int64(0); ; {
		recs, err := patiently(ctx, unavailable, func() ([]dsclient.OffsetRecord[jobRecord], error) { return j.stream.Read(ctx, from, 512) })
		if err != nil {
			return nil, fmt.Errorf("wings: read %s at %d: %w", jobStateStream, from, err)
		}
		if len(recs) == 0 {
			break
		}
		for _, r := range recs {
			from = r.Offset + 1
			id := r.Record.Job.ID
			if id == "" {
				continue
			}
			if r.Record.Settled {
				delete(latest, id)
				continue
			}
			if _, seen := latest[id]; !seen {
				order = append(order, id)
			}
			latest[id] = r.Record
		}
	}
	var out []jobRecord
	for _, id := range order {
		if r, ok := latest[id]; ok {
			out = append(out, r)
		}
	}
	return out, nil
}
