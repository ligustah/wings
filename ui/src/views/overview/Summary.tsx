import { Elapsed } from "../../components/Elapsed";
import { Tile } from "../../components/Tile";
import { num, pct, plural, usd } from "../../lib/format";
import { earliest, useNow } from "../../lib/time";
import { useLive } from "../../live/store";
import { countStates, isWaiting } from "./jobs";

// Work waiting longer than this is worth noticing.
const LONG_WAIT_MS = 30_000;

/** Summary is the cluster right now, in tiles. */
export function Summary() {
  return (
    <div className="tiles">
      <WorkersTile />
      <JobTiles />
      <WaitingTile />
      <CpuTile />
      <CostTile />
    </div>
  );
}

function useLiveWorkers() {
  return Object.values(useLive((s) => s.workers) ?? {}).filter((w) => !w.dead);
}

function WorkersTile() {
  const workers = useLiveWorkers();
  const booting = useLive((s) => s.booting)?.length;
  const min = useLive((s) => s.status.minWorkers);
  const max = useLive((s) => s.status.maxWorkers);
  const draining = workers.filter((w) => w.draining).length;
  const notes = [draining && `${draining} more draining`, booting && `${booting} starting`, `min ${min} · max ${max}`];
  return <Tile label="Workers" value={workers.length - draining} note={notes.filter(Boolean).join(" · ")} />;
}

function JobTiles() {
  const jobs = Object.values(useLive((s) => s.pending) ?? {});
  const sample = Object.values(useLive((s) => s.sched?.series) ?? {}).at(-1);
  const counts = countStates(jobs);
  // The sample caps each worker at its slots; the jobs past them wait there.
  const running = sample?.total.running ?? counts.running;
  const slots = sample?.slots ?? 0;
  return (
    <>
      <Tile
        label="Slots busy"
        value={slots ? `${running} / ${slots}` : running}
        note={slots ? `${pct(running / slots)} now` : "slots not known yet"}
      />
      <Tile label="Blocked" value={counts.blocked + counts.evicted} note="waiting on a channel or call, without a slot" />
      <Tile
        label="Outstanding"
        value={jobs.length}
        note={counts.yielded ? `jobs held · ${counts.yielded} off every worker by choice` : "jobs the coordinator holds"}
      />
    </>
  );
}

function WaitingTile() {
  const waiting = Object.values(useLive((s) => s.pending) ?? {}).filter(isWaiting);
  const oldest = earliest(waiting.map((j) => j.since));
  const now = useNow();
  if (oldest === undefined) return <Tile label="Waiting" value={0} note="nothing queued" />;
  const placed = waiting.filter((j) => j.state === "dispatched").length;
  return (
    <Tile
      label="Waiting"
      value={waiting.length}
      tone={now - oldest > LONG_WAIT_MS && "warn"}
      note={
        <>
          {placed} on a worker · {waiting.length - placed} unplaced · oldest <Elapsed since={oldest} />
        </>
      }
    />
  );
}

function CpuTile() {
  const stats = useLiveWorkers().flatMap((w) => w.stats ?? []);
  if (!stats.length) return null;
  const used = stats.reduce((sum, s) => sum + s.cpu, 0);
  const cores = stats.reduce((sum, s) => sum + s.cpus, 0);
  return (
    <Tile
      label="CPU in use"
      value={pct(used / cores)}
      tone={used / cores < 0.3 && "warn"}
      note={`${num(used)} of ${cores} cores · worker processes only`}
    />
  );
}

function CostTile() {
  const spent = useLive((s) => s.status.spentUSD);
  const workers = useLiveWorkers();
  const priced = workers.filter((w) => w.pricePerHour);
  if (!priced.length && !spent) return null;
  const perHour = priced.reduce((sum, w) => sum + w.pricePerHour!, 0);
  const machines =
    priced.length === workers.length ? plural(workers.length, "machine") : `${priced.length} of ${workers.length} priced`;
  return (
    <Tile
      label="Fleet cost"
      value={`${usd(perHour)}/h`}
      note={spent ? `${usd(spent)} spent so far · ${machines}` : machines}
    />
  );
}
