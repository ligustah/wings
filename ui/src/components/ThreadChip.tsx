import { memo, type CSSProperties } from "react";
import { bytes } from "../lib/format";
import type { Job } from "../live/types";
import { routeHref } from "../route";
import { reportShare, reportText } from "./JobReport";

/** ThreadChip links to a job's thread, filled as far as the job says it is. */
export const ThreadChip = memo(function ThreadChip({ id, job }: { id: string; job: Job }) {
  const { report } = job;
  const style = report?.total ? ({ "--done": `${100 * reportShare(report)}%` } as CSSProperties) : undefined;
  const label = (
    <>
      {job.thread ?? id}
      {job.moves && ` ⇄${job.moves}`}
    </>
  );
  const props = { className: `chip-thread ${job.state} ${style ? "filled" : ""}`, style, title: describe(job) };
  if (!job.run || !job.thread) return <span {...props}>{label}</span>;
  return (
    <a {...props} href={routeHref({ view: "run", run: job.run, thread: job.thread })}>
      {label}
    </a>
  );
});

function describe(job: Job): string {
  const facts = [
    job.fn,
    job.state,
    job.moves && `moved ${job.moves}×`,
    job.stateBytes && `${bytes(job.stateBytes)} to replay`,
  ];
  return [facts.filter(Boolean).join(" · "), job.report && reportText(job.report, Date.now()), job.progress]
    .filter(Boolean)
    .join("\n");
}
