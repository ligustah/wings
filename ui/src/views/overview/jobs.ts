import { byId } from "../../lib/format";
import type { Job, JobState } from "../../live/types";

export const STATES: JobState[] = ["running", "blocked", "evicted", "dispatched", "queued", "requeued", "yielded"];

const WAITING = new Set<JobState>(["queued", "requeued", "dispatched"]);

/** isWaiting says whether a job has yet to be started. */
export const isWaiting = (job: Job) => WAITING.has(job.state);

export type JobEntry = [id: string, job: Job];

export const byThread = ([a, x]: JobEntry, [b, y]: JobEntry) => byId(x.thread ?? a, y.thread ?? b);

export const byState = (a: JobEntry, b: JobEntry) =>
  STATES.indexOf(a[1].state) - STATES.indexOf(b[1].state) || byThread(a, b);

export function countStates(jobs: Job[]): Record<JobState, number> {
  const counts = Object.fromEntries(STATES.map((s) => [s, 0])) as Record<JobState, number>;
  for (const job of jobs) counts[job.state]++;
  return counts;
}
