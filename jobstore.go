package wings

import (
	"maps"
	"time"

	"github.com/ligustah/wings/flow"
)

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
	// MirrorFrom is, by attempt, where on its worker's mirror its result can
	// first appear.
	MirrorFrom map[int]int64  `json:"mirrorFrom,omitempty"`
	Placed     bool           `json:"placed,omitempty"`
	Yield      *yieldEnvelope `json:"yield,omitempty"`
	// ConsumeBase is the channel's consumed count when a send yielded.
	ConsumeBase uint64 `json:"consumeBase,omitempty"`
	InfraMoves  int    `json:"infraMoves,omitempty"`
	Settled     bool   `json:"settled,omitempty"`
	// At is when the record was made: before the job it describes was sent.
	At time.Time `json:"at"`
}

func (r jobRecord) stateKey() string { return r.Job.ID }
func (r jobRecord) removed() bool    { return r.Settled }

func settledJob(id string) jobRecord { return jobRecord{Job: jobEnvelope{ID: id}, Settled: true} }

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
		Job: p.job, Origin: p.origin, Worker: workerID(p.worker), Ran: ranIDs(p.ran), MirrorFrom: maps.Clone(p.mirrorFrom),
		Placed: p.placed, Yield: p.yield, ConsumeBase: p.consumeBase, InfraMoves: p.infraMoves,
		At: time.Now(),
	}
}
