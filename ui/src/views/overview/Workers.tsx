import { memo, useMemo } from "react";
import { Elapsed } from "../../components/Elapsed";
import { Section } from "../../components/Section";
import { Sparkline } from "../../components/Sparkline";
import { Table } from "../../components/Table";
import { ThreadChip } from "../../components/ThreadChip";
import { byId, num, pct, usd } from "../../lib/format";
import { useLive } from "../../live/store";
import type { BootingMachine, SchedWorker, Worker } from "../../live/types";
import { byState, countStates, type JobEntry } from "./jobs";

const COLUMNS = [
  { title: "worker" },
  { title: "state" },
  { title: "slots" },
  { title: "last 10 min", numeric: true },
  { title: "resources" },
  { title: "threads here" },
];

const NO_JOBS: JobEntry[] = [];

/** Workers lists the machines, what they are doing and what they have left. */
export function Workers() {
  const workers = useLive((s) => s.workers) ?? {};
  const booting = useLive((s) => s.booting) ?? [];
  const recent = useLive((s) => s.sched?.workers) ?? {};
  const jobs = useJobsByWorker();
  const ids = Object.keys(workers).sort(byId);
  return (
    <Section title="Workers">
      <Table columns={COLUMNS} empty={ids.length + booting.length ? undefined : "no workers"}>
        {booting.map((machine, i) => (
          <BootingRow key={machine.lease ?? i} machine={machine} />
        ))}
        {ids.map((id) => (
          <WorkerRow key={id} id={id} worker={workers[id]!} jobs={jobs.get(id) ?? NO_JOBS} recent={recent[id]} />
        ))}
      </Table>
    </Section>
  );
}

function useJobsByWorker(): Map<string, JobEntry[]> {
  const pending = useLive((s) => s.pending);
  return useMemo(() => {
    const placed = Object.entries(pending ?? {}).filter(([, job]) => job.worker);
    return Map.groupBy(placed.sort(byState), ([, job]) => job.worker!);
  }, [pending]);
}

function BootingRow({ machine }: { machine: BootingMachine }) {
  return (
    <tr>
      <td className="mono">
        {machine.lease ?? "new machine"}
        <div className="small">{machine.type}</div>
      </td>
      <td className="hint nowrap">
        <span className="spinner" />
        {machine.phase === "starting" ? "starting worker" : "provisioning"}
      </td>
      <td colSpan={4} className="hint">
        asked for <Elapsed since={machine.since} /> ago
      </td>
    </tr>
  );
}

interface WorkerRowProps {
  id: string;
  worker: Worker;
  jobs: JobEntry[];
  /** What it did over the scheduling window. */
  recent?: SchedWorker;
}

function WorkerRow({ id, worker, jobs, recent }: WorkerRowProps) {
  return (
    <tr>
      <td className="mono nowrap">
        {id}
        <div className="small">
          {worker.kind}
          {worker.pricePerHour && ` · ${usd(worker.pricePerHour, 3)}/h`}
        </div>
      </td>
      <td>
        <WorkerState worker={worker} />
      </td>
      <td>
        <Slots worker={worker} jobs={jobs} />
      </td>
      <td className="num">{recent ? <Recent recent={recent} /> : "—"}</td>
      <td>
        <Resources worker={worker} cpu={recent?.cpu} />
      </td>
      <td>
        <div className="chips">
          {jobs.map(([job, j]) => (
            <ThreadChip key={job} id={job} job={j} />
          ))}
        </div>
      </td>
    </tr>
  );
}

function WorkerState({ worker }: { worker: Worker }) {
  if (worker.dead) return <span className="bad">dead</span>;
  if (worker.draining) return <span className="warn">draining</span>;
  if (worker.emptying) {
    return (
      <span className="warn" title="Its threads are moving to fuller workers so that it can be retired.">
        emptying
      </span>
    );
  }
  if (worker.inflight === 0 && worker.idleSince) {
    return (
      <span className="hint nowrap">
        idle <Elapsed since={worker.idleSince} />
      </span>
    );
  }
  return <>live</>;
}

function Slots({ worker, jobs }: { worker: Worker; jobs: JobEntry[] }) {
  const slots = useLive((s) => s.status.concurrency) || worker.stats?.slots;
  const counts = countStates(jobs.map(([, job]) => job));
  // A worker runs no more than its slots; the rest it was handed wait there.
  const running = Math.min(counts.running, slots ?? counts.running);
  const queued = counts.dispatched + counts.running - running;
  const blocked = counts.blocked + counts.evicted;
  return (
    <>
      <div className="small nowrap">
        {running}
        {slots && ` / ${slots}`} running
        {queued > 0 && <span className="warn"> · {queued} queued here</span>}
        {blocked > 0 && ` · ${blocked} blocked`}
      </div>
      <div className="slot-bar">
        <i style={{ width: `${(100 * running) / Math.max(1, slots ?? running)}%` }} />
      </div>
    </>
  );
}

function Recent({ recent }: { recent: SchedWorker }) {
  return (
    <>
      {recent.utilization === undefined ? `${num(recent.busy)} running` : `${pct(recent.utilization)} busy`}
      <div className="small">
        {pct(recent.idle)} idle{recent.queued >= 0.1 && ` · ${num(recent.queued)} queued`}
      </div>
    </>
  );
}

const Resources = memo(function Resources({ worker, cpu }: { worker: Worker; cpu?: Record<string, number> }) {
  const { stats, advice } = worker;
  if (!stats) return <>—</>;
  return (
    <>
      <div className="resources">
        {num(stats.cpu)} / {stats.cpus} cores
        {cpu && <Sparkline values={cpu} />}
      </div>
      <div className="small">
        {stats.load !== undefined && `load ${num(stats.load)} · `}
        {Math.round(stats.heapMB)} MB heap · {Math.round(stats.mappedMB)} MB mapped · {stats.goroutines} goroutines
        {stats.waiting > 0 && <span className="warn"> · {stats.waiting} waiting for a slot</span>}
      </div>
      {advice && (
        <div className="small warn">
          {advice.slots} slots saturate {advice.cpus} cores · try -concurrency {advice.suggested}
        </div>
      )}
    </>
  );
});
