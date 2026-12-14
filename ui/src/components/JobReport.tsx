import { elapsed, num } from "../lib/format";
import { useNow } from "../lib/time";
import type { Job, Report } from "../live/types";

/** JobReport shows how far a job says it is, and the last thing it noted. */
export function JobReport({ job }: { job: Job }) {
  return (
    <>
      {job.report && <Meter report={job.report} />}
      {job.progress && (
        <div className="progress-note" title={job.progress}>
          {job.progress}
        </div>
      )}
    </>
  );
}

function Meter({ report }: { report: Report }) {
  const text = reportText(report, useNow());
  return (
    <div className="report" title={text}>
      {report.total !== undefined && (
        <div className="meter">
          <i style={{ width: `${100 * reportShare(report)}%` }} />
        </div>
      )}
      <div className="report-text">{text}</div>
    </div>
  );
}

/** reportShare is how much of its work a job says is done, from 0 to 1. */
export const reportShare = (r: Report) => (r.total ? Math.min(1, (r.done ?? 0) / r.total) : 0);

/** reportText says how far a job is, how fast it goes and when it will be done. */
export function reportText(r: Report, now: number): string {
  const done = (r.done ?? 0).toLocaleString();
  const parts = [`${r.total ? `${done} / ${r.total.toLocaleString()}` : done} ${r.note ?? (r.total ? "" : "done")}`];
  if (r.total) parts.push(Math.floor(100 * reportShare(r)) + "%");
  if (r.rate) parts.push(num(r.rate) + "/s");
  if (r.eta) {
    const left = Date.parse(r.eta) - now;
    parts.push(left > 0 ? "ETA " + elapsed(left) : "due now");
  }
  return parts.map((s) => s.trim()).join(" · ");
}
