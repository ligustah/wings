// Package wings runs [flow] workflows across a fleet of workers.
//
// Work is written against package flow: functions declared with [flow.Define]
// and a root marked with [flow.Main]. A [Cluster] runs it. Where each call runs
// — a goroutine in this process, a child process, or a cloud VM — is chosen at
// startup by the [Target], and changes nothing about the code:
//
//	var Render = flow.Define(func(ctx flow.Context, f Frame) (Image, error) {
//		return render(f)
//	})
//
//	var Frames = flow.Define(func(ctx flow.Context, job Job) (flow.None, error) {
//		_, err := ctx.Map(Render, job.Frames)
//		return flow.None{}, err
//	})
//	var _ = flow.Main(Frames)
//
// A definition's name is inferred from the variable it is assigned to;
// [flow.WithName] overrides it.
//
// You write a library package, not a main. The wings build command generates
// the coordinator and worker mains; [Start] and [Cluster] are also usable
// directly.
//
// # Workers
//
// A wings program is compiled twice: a coordinator, and a worker embedded in
// it. Work functions must be registered by [flow.Define] at package scope, so
// both halves have them. On a worker, [Start] serves until shutdown and never
// returns; code before it runs on every worker.
//
// # Semantics
//
// Delivery is at-least-once — a work function may physically run more than once
// — but processing is exactly-once: a call's result is recorded and replayed, so
// the workflow observes it a single time. Make side-effecting functions
// idempotent, and independent of the coordinator's machine: a worker shares no
// filesystem, globals, or handles with it.
//
// Two bounds declared with [flow.WithTimeout] and [flow.WithHeartbeatTimeout]
// govern a long job: exceeding the total fails the call; going quiet past the
// heartbeat moves it to another worker, resuming from its last
// [flow.Context.Heartbeat].
//
// Large output does not belong in a result; stream it over a [flow.Channel]
// with [flow.ByteWriter] and [flow.ByteReader]. A per-job event log a retry can
// resume from uses [Record] and [Replay].
//
// # Keeping state small
//
// A run's durable footprint is its threads' histories plus the data on its
// channels. A call that ran on a worker has its history and the channels it
// created dropped when it returns: only its recorded result is read again. So a
// long run stays small when its work is many short calls on workers.
//
// A resume re-runs the run body and the calls that ran on the coordinator, so
// the channels those create are kept until the run completes. Blobs are kept
// until [Cluster.PruneBlobs], and a finished job's recordings until
// [Recording.Discard].
//
// The run body is the one thread that lives for the whole run; keep its own
// state small. Fan work out to calls and forked threads that return, gather
// their results, and hold as little as possible in the body's own variables.
//
// Move bulk data over a [flow.Channel] rather than through results or the body's
// memory. A shared channel keeps one copy of each value, on the coordinator's
// stream for that channel, for as long as the channel is kept. A receiver
// records only which value it took, not the bytes, and reads them back from that
// one copy on a replay.
//
// [Config.RetainHistory] and [Config.RetainChannelData] turn the two reclaims
// off, keeping a returned call's history or its channel data for inspection and
// step-by-step replay while debugging; both default to reclaiming.
package wings
