import { useMemo, useState } from "react";
import { Badge } from "../../components/Badge";
import { Elapsed } from "../../components/Elapsed";
import { JobReport } from "../../components/JobReport";
import { Section } from "../../components/Section";
import { Table } from "../../components/Table";
import { ThreadChip } from "../../components/ThreadChip";
import { earliest } from "../../lib/time";
import { useLive } from "../../live/store";
import type { Job } from "../../live/types";
import { byThread, countStates, isWaiting, type JobEntry, STATES } from "./jobs";

const COLUMNS = [{ title: "function" }, { title: "state" }, { title: "worker" }, { title: "time", numeric: true }];

/** Outstanding lists the jobs not finished yet, by the function they run. */
export function Outstanding() {
  const pending = useLive((s) => s.pending);
  const groups = useMemo(() => {
    const byFn = Map.groupBy(Object.entries(pending ?? {}), ([, job]) => job.fn ?? "(run code)");
    return [...byFn].sort(([a, x], [b, y]) => y.length - x.length || a.localeCompare(b));
  }, [pending]);
  return (
    <Section title="Outstanding by function">
      <Table columns={COLUMNS} empty={groups.length ? undefined : "nothing outstanding"}>
        {groups.map(([fn, jobs]) => (
          <FunctionRows key={fn} fn={fn} jobs={jobs} />
        ))}
      </Table>
    </Section>
  );
}

function FunctionRows({ fn, jobs }: { fn: string; jobs: JobEntry[] }) {
  const [open, setOpen] = useState(false);
  const all = jobs.map(([, job]) => job);
  const counts = countStates(all);
  const longest = earliest(all.map((j) => j.started));
  const oldest = earliest(all.filter(isWaiting).map((j) => j.since));
  return (
    <>
      <tr className="expandable" onClick={() => setOpen(!open)}>
        <td>
          <button aria-expanded={open}>
            {open ? "▾" : "▸"} <b>{fn}</b> <span className="hint">×{jobs.length}</span>
          </button>
        </td>
        <td colSpan={2}>
          <div className="chips">
            {STATES.filter((s) => counts[s]).map((s) => (
              <span key={s}>
                <Badge state={s} /> <b>{counts[s]}</b>
              </span>
            ))}
          </div>
        </td>
        <td className="num">
          {longest && (
            <>
              longest run <Elapsed since={longest} />
            </>
          )}
          {oldest && (
            <div className="small">
              oldest wait <Elapsed since={oldest} />
            </div>
          )}
        </td>
      </tr>
      {open && [...jobs].sort(byThread).map(([id, job]) => <JobRow key={id} id={id} job={job} />)}
    </>
  );
}

function JobRow({ id, job }: { id: string; job: Job }) {
  return (
    <tr className="nested">
      <td>
        <ThreadChip id={id} job={job} /> <span className="hint">{job.run}</span>
      </td>
      <td>
        <Badge state={job.state} />
        {job.attempt > 0 && <span className="warn"> ⟳{job.attempt + 1}</span>}
      </td>
      <td className="mono">
        {job.worker ?? "—"}
        <JobReport job={job} />
      </td>
      <td className="num">
        {job.started ? "running " : "waiting "}
        <Elapsed since={job.started ?? job.since} />
        {job.beat && (
          <div className="small">
            heard from <Elapsed since={job.beat} /> ago
          </div>
        )}
      </td>
    </tr>
  );
}
