# wings

Define a typed Go function. Call it across a cluster that did not exist a minute ago.

```go
var Render = flow.Define(func(ctx flow.Context, f Frame) (Image, error) {
    return render(f)
})

// A root, marked with flow.Main, runs as a flow once the cluster is up.
var Frames = flow.Define(func(ctx flow.Context, job Job) (flow.None, error) {
    images, err := ctx.Map(Render, job.Frames)   // runs wherever the workers are
    if err != nil {
        return flow.None{}, err
    }
    return flow.None{}, write(images, job.Out)
})
var _ = flow.Main(Frames)
```

Both are plain functions declared with `flow.Define`: one called or forked is what
another system would call an activity; one marked `flow.Main` is what it would call
a workflow. Same declaration, same replay, same durability. They are written against
[`flow`](flow), a durable-execution package that knows nothing about clusters; wings
is where a flow's calls go to run. Where that is — goroutines here, child processes,
or cloud VMs provisioned on demand — is a flag at run time, not a change to the code:

```sh
./myapp -target inprocess          # goroutines in this process
./myapp -target local -workers 4   # child processes on this machine
./myapp -target remote -workers 8 -provider gcp \
        -gcp.project my-proj -gcp.zone europe-west1-b
```

Or let the worker count follow the queue:

```sh
./myapp -target remote -min-workers 2 -max-workers 16 -jobs-per-worker 4 \
        -provider gcp -gcp.project my-proj -gcp.zone europe-west1-b
```

Your program names no cloud, imports no SDK, and holds no credentials.

## What you write

A **library** package, not a `main`. `wings build` generates both mains and imports
your package into each.

```go
package job

import "github.com/ligustah/wings/flow"

var Render = flow.Define(func(ctx flow.Context, f Frame) (Image, error) {
    return render(f)
})

var Frames = flow.Define(func(ctx flow.Context, job Job) (flow.None, error) {
    images, err := ctx.Map(Render, job.Frames)
    if err != nil {
        return flow.None{}, err
    }
    return flow.None{}, write(images, job.Out)
})
var _ = flow.Main(Frames)
```

A definition's name is inferred from the variable it is assigned to — `Render`,
`Frames` — so `flow.WithName("…")` is needed only to override it. The name identifies
the function in a run's history and on the wire.

Mark one root with `flow.Main` and the binary runs it; mark several and it takes
`-workflow <name>`. The input is a typed value given as JSON, and is part of the run's
history — a coordinator restarted over the same `-dir` replays the recorded input:

```sh
./myapp -target local -input '{"frames":["a.blend","b.blend"],"out":"./frames"}'
./myapp -target local -input @job.json
```

A coordinator started over a `-dir` that already holds a cluster carries on every run
left unfinished there, beside the one it was asked to run — with no workflow named, it
resumes them alone. Each setting whose flag is not given (the fleet's size and scaling,
`-concurrency`, `-cpus-per-job` or `-cores-per-job`, `-mem-per-job`, `-fill-cpu`, the bounds and attempts, retention, `-compression`,
`-commit-interval`, `-preempt-after`) is the one the cluster last ran with.

## Build

`wings build` compiles a worker for each `-worker` platform (default
`linux/amd64,linux/arm64`) and embeds them in the coordinator, so the coordinator is
self-contained — no Go toolchain, no source tree — and each machine gets the worker
for its own CPU.

```sh
go run github.com/ligustah/wings/cmd/wings build \
    -pkg ./job -coordinator windows/amd64 -o myapp.exe
```

| | contains | built for |
|---|---|---|
| **worker** | your work functions, the worker loop | the machines it runs on |
| **coordinator** | your functions, your workflows, the providers, the embedded worker | the machine you run it on |

Only the worker is cross-compiled, and it does not link the cloud SDK that deploys
it. `-providers` picks which clouds the coordinator can reach (default `gcp`).

## Delivery and processing

Delivery is **at-least-once**: a worker owns its queue, so when it dies the
coordinator redispatches whatever it had not heard back about, and a job interrupted
late may run twice. Processing is **exactly-once**: a call's result is recorded and
replayed, so a workflow observes it a single time however many times the job
physically ran. Make side-effecting work functions idempotent, and independent of the
coordinator's machine — a worker shares no filesystem, globals, or handles with it.

A work function that returns an error is a normal result (the message crosses the
boundary, not the error value). One that panics costs one job, not the worker.

## Long jobs

Two bounds, declared beside the work, because "too slow" and "stuck" deserve
different answers:

```go
var Transcode = flow.Define(transcode,
    flow.WithTimeout(2*time.Hour),             // total: exceeding it FAILS the call
    flow.WithHeartbeatTimeout(30*time.Second), // quiet: exceeding it MOVES it
)
```

`WithTimeout` fails a call that runs too long (retrying would spend the same time for
the same answer). `WithHeartbeatTimeout` moves a job that goes quiet to another
worker. Moving is affordable because a job reports where it got to:

```go
func transcode(ctx flow.Context, in Job) (Out, error) {
    from, _, err := ctx.Checkpoint[int]()   // 0 on the first attempt
    if err != nil {
        return Out{}, err
    }
    for i := from; i < in.Frames; i++ {
        // ... one frame ...
        ctx.Heartbeat(i + 1)
    }
}
```

Only the latest heartbeat survives — a position, not a log — and the next attempt
resumes from it. A job whose phases are expensive breaks them into calls to other
functions: each call's result is recorded, so a move replays the phases that finished
and runs the rest.

To show people how far a call has got, report it:

```go
ctx.Report(flow.Report{Done: int64(i + 1), Total: int64(in.Frames), Note: "frames"})
```

The dashboard shows the job's latest report as a progress bar, with its rate and an
ETA taken from the last two minutes of reports. Report is cheap and never waits on
the network, so call it per item. It keeps the call alive under
`WithHeartbeatTimeout` but saves no checkpoint, so a call that should resume still
heartbeats.

## Channels

A `flow.Channel` travels in a call's input like any other value; two functions on two
workers can share one. On the wire it is a durable stream relayed through the
coordinator: each value goes to one receiver, capacity holds across machines, and
receives replay in the recorded order.

Large output does not belong in a result. Stream it over a channel of `flow.Bytes`,
which `flow.ByteWriter` and `flow.ByteReader` turn into an `io.Writer` and
`io.Reader`:

```go
var Render = flow.Define(func(ctx flow.Context, in RenderIn) (flow.None, error) {
    w := flow.NewByteWriter(ctx, in.Out)   // an ordinary io.Writer
    defer w.Close()
    return flow.None{}, encode(w)
})

// The workflow makes the channel, forks the render with the write side, and
// reads the bytes back from the read side.
out := ctx.NewBufferedChannel[flow.Bytes](8)
done := ctx.Go(Render, RenderIn{Out: out.Writer()})
_, err := io.Copy(dst, flow.NewByteReader(ctx, out.Reader()))
```

Chunks are `flow.ByteChunk` in size, recorded and replayed like any channel value, so
a moved job gets back exactly what it streamed.

Where a channel is drained matters. A `Recv` on the run's own thread takes from a
buffer the coordinator holds; a `Recv` on a *worker* thread is a round trip to the
coordinator per item — a want, a park, and a wake. For a high-volume channel, drain
it on the run's own thread (or a thread that stays on the coordinator) rather than
forking the draining loop onto a worker.

`NewUnboundedChannel` has no capacity limit: `Send` never blocks and a sender is
never parked. A parked sender can be *unloaded* — its attempt cancelled and its
whole job replayed on the next one — so when the receiver is guaranteed to drain
the channel, an unbounded channel avoids that cost. It can grow without limit if
the receiver falls behind, so use it only where the drain keeps up.

## Recordings

A long job's progress is often a sequence of events. `Record` keeps one on a durable
stream copied to the coordinator; a moved attempt is handed what its predecessors
wrote, through `Priors`, and replays it to catch up.

```go
rec, err := wings.Record[Event](ctx, "replay")
for step := range simulation(ctx) {
    if err := rec.Record(step.Event()); err != nil { return Result{}, err }
}
if err := rec.Close(); err != nil { return Result{}, err }
return Result{Replay: rec.Recording()}, nil    // a handle, not the events
```

## Inspecting a run

`-ui 127.0.0.1:8080` serves a read-only web UI and JSON API on the coordinator: the
cluster's workers and pending queue, the runs it has recorded, and each run's threads
with their decoded event timeline.

```
./myapp -target local -workers 4 -ui 127.0.0.1:8080
```

To look at a run that has already stopped, point `-inspect` at its `-dir` — it serves
the same UI over the recorded history and runs no workflow:

```
./myapp -inspect ./wings-data -ui 127.0.0.1:8080
```

The UI follows one server-sent-events stream, which the API offers to anything else
too. It belongs to the UI of the same version and changes with it:

| request | answer |
|---|---|
| `GET /api/live?view=overview\|run\|streams&run=` | the view's whole state, then a [JSON merge patch](https://www.rfc-editor.org/rfc/rfc7396) whenever something changed |
| `GET /api/state?view=…&run=` | the same state, once |
| `GET /api/runs/{run}/threads/{thread}` | a page of a thread's newest events; `from=` or `before=` an offset reads others, `limit=` sets the size |
| `GET /api/metrics?worker=` | one worker's latest metrics |

Histories are complete in the coordinator's engine for the in-process and
`-local-shared-broker` targets; for a target where each worker keeps its own data,
`-inspect` that directory instead.

The UI is a React app in `ui/`, built into `ui/dist`, which is committed and embedded:
using wings needs no Node. To work on it, start a program with `-ui` and run
`npm --prefix ui run dev`; `WINGS_UI` names the coordinator when it is not on
`http://127.0.0.1:8080`. `go generate .` builds it.

## Autoscaling

Set `-max-workers` (or `Config.Scaling`) and wings sizes the fleet from the queue:
once jobs have been queued for as long as a worker takes to boot, it adds their
average number ÷ `-jobs-per-worker`, rounded, within `[-min-workers, -max-workers]`.
The policy names no provider, so the same numbers add goroutines, child processes, or
VMs depending only on `-target`.

| flag | meaning |
|---|---|
| `-max-workers` | ceiling; setting it turns autoscaling on |
| `-min-workers` | floor, held even with an empty queue (at least 1) |
| `-jobs-per-worker` | jobs one worker should carry (default: `-concurrency`, else the slots the live workers have on average) |
| `-idle-timeout` | how long a worker must sit idle before retirement (default 60s) |
| `-scale-interval` | how often the policy runs (default 2s) |
| `-max-scale-step` | most workers one decision may add |

For a fleet of mixed machine types, leave `-concurrency` unset and give
`-cpus-per-job` (default 1, fractions fine): each worker then runs one thread per that
many CPUs of its own machine, rounded down and at least one. `-cores-per-job` counts
physical cores instead of hardware threads, so a fleet mixing machines with SMT (two
threads a core, most x86) and without (Arm, t2d) gives a job the same share of each.
`-mem-per-job` adds memory (GiB): a machine runs no more jobs than its scarcest
resource holds, so 6 GiB a job runs two on a 16 GiB machine with CPUs to spare.
`-fill-cpu` makes those a starting point: each worker adds a slot while all it has are
in use and its CPUs are not full. One whose load average is past 120% (Linux only)
gives a slot up and has a thread moved, if another worker has a slot and CPU free. A
worker runs at most two jobs per CPU, leaves a tenth of memory free, and `-mem-per-job` still
caps it. A scale-up counts on workers still adding slots to reach the most they may,
so it starts few and adds the rest once they are full.
An activity can declare more than these defaults where it is defined; a call of
it then takes as many of its worker's slots as it needs, so big and small jobs
share a machine, and a machine too small for the biggest is never launched:

```go
var Simulate = flow.Define(simulate, flow.WithResources(flow.Resources{Cores: 1, MemoryGB: 6}))
```

While the fleet is above its floor, wings also packs it: workers whose threads fit
in the room the others have get no more work, their threads move off one by one,
each just after it checkpoints, and each worker is retired once empty, without
waiting out `-idle-timeout`. A thread that rarely checkpoints moves anyway when the
work it would redo costs less than the worker's slots idling until it finishes,
which wings reckons from its `ctx.Report` progress. These moves show as "packed" on the Overview.

A plain `-workers N` is the same policy with floor and ceiling at N — a fixed fleet is
*maintained*, so a worker that dies or is preempted is replaced.

## How it works

Every worker owns a pair of [durable-streams](https://github.com/ligustah/durable_streams)
streams for its jobs and results. The coordinator writes jobs to a chosen worker and
tails its results; **workers never talk to each other**, and the coordinator only
dials outward, so it runs from a laptop behind NAT. The coordinator speaks only
`dsclient`; what sits under it is the only difference between targets:

```
Coordinator ──dsclient──> ├─ the cluster's own embedded engine   (in process)
                          ├─ gRPC on 127.0.0.1                    (child process)
                          └─ gRPC through an SSH tunnel           (cloud VM)
```

Durability rests on a few guarantees:

- **A flow run survives a coordinator restart.** Its history lives under `-dir`; a
  coordinator started again over the same directory replays it to where it stopped
  and **rejoins** the threads it had forked rather than forking them again.
- **A cloud machine outlives the process that made it.** wings writes a lease down
  *before* it provisions, and on startup offers every unreleased lease back to the
  provisioner — a live machine is resumed, a dead one destroyed.
- **A worker's output is copied off it while it is up.** What an attempt commits comes
  home as its transactions; a shared channel's outbox is mirrored continuously.

For `-target remote`, per machine: provision → upload the embedded worker → start it
bound to loopback → open an SSH tunnel → dial the broker through it. The broker speaks
no authentication; the tunnel is the access control, and nothing wings starts is
reachable from the internet. Spot instances (`-gcp.spot`) are supported: a
preemption's 30-second notice is used to move the worker's jobs before it dies.

## Peer-to-peer replication

`-p2p` changes the model above: instead of each stream living only on its worker with
the coordinator relaying between them, the nodes form one
[durable-streams](https://github.com/ligustah/durable_streams) cluster and hold
**replicas of one another's streams**. A stream survives the loss of any node up to
its replication factor, and a peer already holds the data — no on-demand catch-up — so
when leadership of a stream moves, compute follows it to a node that already has the
replica rather than copying anything home. The coordinator stays the sole consensus
node; workers are non-voting replica holders.

From a replication factor of 3, a write is acknowledged only once two copies hold it.
While fewer are in sync, such as when a replacement replica is catching up after a
loss, writes wait instead of resting on one copy. Once a stream is down to its last
assigned copy, it keeps taking writes rather than stopping the run, so a further loss
before repair can still lose them.

It is orthogonal to `-target`: `-p2p` over `local` is a loopback cluster of child
processes for testing, over `remote` a cluster across machines.

| flag | meaning |
|---|---|
| `-p2p` | turn peer-to-peer replication on |
| `-p2p-replication-factor` | nodes holding a copy of each stream (0 = default 3) |

For nodes on one host or LAN that is all. To span **different networks** — peers
behind separate NATs — enrol every node onto a [Tailscale](https://tailscale.com)
overlay served by a [Headscale](https://github.com/juanfont/headscale) control
plane you host. Set `HEADSCALE_URL` and `HEADSCALE_PRE_AUTH_KEY` (a `.env` file is
loaded if present) and, with `-p2p`, the coordinator and every worker join that
tailnet, so all cluster traffic — replication, consensus, and job dispatch — rides
it, direct where possible and relayed through DERP otherwise. The control plane
must serve a publicly trusted TLS cert.

```sh
HEADSCALE_URL=https://vpn.example.com HEADSCALE_PRE_AUTH_KEY=hskey-... \
  ./myapp -target remote -workers 4 -p2p -provider gcp -gcp.project p -gcp.zone z
```

## Configuration

Used directly, without `wings build`:

```go
c, err := wings.Start(ctx, wings.Config{
    Target:      wings.Remote(gcp.New(gcp.Config{Project: "p", Zone: "z"})),
    Workers:     8,               // or a Scaling policy
    Concurrency: 4,               // running threads per worker; 0 = the worker decides
    JobTimeout:  5 * time.Minute,
})
defer c.Stop(ctx)   // deletes provisioned machines — they bill until it runs
```

## Clouds and credentials

wings ships three providers: `gcp`, `aws` and `azure`, each registered by
importing its package. They work alike: a comma-separated list of machine
types and zones falls back across them, tried cheapest per job first once their
prices are known; a zone that does not sell a type is dropped, and one out of
capacity is passed over for a while; Spot is the default, and a worker hears its
cloud's notice and hands its jobs over before the machine goes. Prices are read
again as they run out (Spot on AWS hourly, the rest daily), so new machines go
to whatever is cheapest now.

`auto` in the type list (`auto-16` for another size than 8 vCPUs) stands for
every current family in compute, general and memory shapes, x86 and Arm
([`gcp.Candidates`](gcp/candidates.go), [`aws.Candidates`](aws/candidates.go),
[`azure.Candidates`](azure/candidates.go)):
the jobs' CPU, core and memory needs then pick the type cheapest per job, and a
type too small for a job is never launched.

`-bench` measures each machine type on your own workload and keeps the result
for that build; it never runs unasked. Later runs of the build then pick by
`-prefer`: `value` (the default, least measured time per operation at today's
price), `fastest`, or `cheapest` (per job-hour, measurements aside).

```sh
./myapp -target remote -provider gcp -gcp.project my-proj \
        -gcp.zone europe-west1-b,europe-west1-c -gcp.machine-type n4-highcpu-8,c4a-highcpu-8
./myapp -target remote -provider aws -aws.region eu-north-1 \
        -aws.zone eu-north-1a,eu-north-1b -aws.instance-type m7a.2xlarge,c6g.2xlarge
./myapp -target remote -provider azure -azure.subscription $SUB -azure.location swedencentral \
        -azure.zone 1,2,3 -azure.vm-size auto -azure.credentials wings-azure.json
```

`-provider auto` uses every linked cloud its flags configure (a cloud missing its
region or zone flags is left out, and the log says why). With `-mix on` each new
machine goes to the best offer of any of them; with `-mix off` the cloud with
the cheapest offer is used alone, and the next only when it cannot supply. The
default, `-mix auto`, mixes unless `-p2p`: p2p nodes replicate one another's
streams, so spanning clouds would pay egress on all of it.

The coordinator needs credentials allowed to manage instances, and no more.
`wings permissions` prints the commands that make such an identity — a service
account with a custom role holding [`gcp.Permissions`](gcp/setup.go), an IAM
user with an inline policy granting [`aws.Actions`](aws/setup.go), or a service
principal with custom roles holding [`azure.Actions`](azure/setup.go) in one
resource group and reading VM sizes across the subscription — and runs them with
`-apply`, as whoever the gcloud, aws or az CLI is logged in as:

```sh
wings permissions gcp -project my-proj -key wings-key.json   # then GOOGLE_APPLICATION_CREDENTIALS=wings-key.json
wings permissions aws -key wings-key.json                    # then AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY from it
wings permissions azure -subscription $SUB -location swedencentral   # then -azure.credentials wings-azure.json
```

On GCP the project's network must let SSH in (the default network's
`default-allow-ssh` rule does); on AWS wings makes a security group per instance
unless `aws.Config.SecurityGroupIDs` names one; on Azure it keeps one virtual
network and SSH security group per location in the resource group, and a public
IP and network interface per VM, deleted with it. A new Azure subscription's
Spot vCPU quota is small: ask for more before a big run.

## Other clouds

[`wings/cloud`](cloud) is what the providers share: implement its `Offer` — one
machine type in one zone, created, found, probed and deleted through your cloud's
API — and `cloud.New` does the rest. Or implement `Provider` from scratch, and
register it from an `init`, the way a database driver does;
`wings build -providers you/cloud` links it in as `-provider yourcloud`. Or export
`func Provisioner() wings.Provisioner` from your package to bake one in.

```go
type Provisioner interface {
    Provision(ctx context.Context, leases []string) ([]Machine, error)
}

type Machine interface {
    ID() string
    Upload(ctx context.Context, src io.Reader, size int64, remotePath string) error
    Start(ctx context.Context, cmd string, env map[string]string) error
    Forward(ctx context.Context, remotePort int) (localAddr string, err error)
    Close(ctx context.Context) error
}
```

Leases are identities wings mints before it creates anything; your implementation
makes each machine findable by its lease, and `ID()` returns it. Implement
`Reattacher` too so a restarted coordinator can recover running machines, and
`Releaser` so that shutting down deletes every machine wings ever asked for, even
one it lost hold of.

### Several clouds in one run

`-provider` takes a priority-ordered list, each entry with an optional `:cap`, so a
run fills the first cloud and spills the rest to the next:

```sh
./myapp -target remote -workers 12 -provider gcp:8,aws \
        -gcp.project my-proj -gcp.zone europe-west1-b -aws.region eu-west-1
```

In code, `wings.Provisioners` builds the same chain; a member that fails or comes up
short spills its leases to the one after it.

```go
wings.Remote(wings.Provisioners(
    wings.ProvisionerSpec{Provisioner: gcp.New(gcpCfg), Cap: 8},
    wings.ProvisionerSpec{Provisioner: aws.New(awsCfg)},
))
```

## Requirements

- Go 1.27+ (generic methods)

## Example

[`examples/digest`](examples/digest) is a complete program — one work function and a
coordinator body, naming no cloud — that runs on all three targets.

```sh
go run ./cmd/wings build -pkg ./examples/digest -o digest
./digest -target local -workers 4 -jobs 32
```
