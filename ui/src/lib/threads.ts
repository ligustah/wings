import type { Job, ThreadInfo } from "../live/types";
import { byId } from "./format";

/** A thread of the run looked at: its recorded header, or what its job says. */
export interface Thread extends ThreadInfo {
  /** Its outstanding job, if it has one. */
  job?: Job;
  /** When it ended, or when a stopped run last heard of it; absent while it lives. */
  ended?: string;
  /** Set when nothing is recorded here yet: its history is still on its worker. */
  unrecorded?: boolean;
}

export interface ThreadTree {
  threads: Map<string, Thread>;
  children: Map<string, string[]>;
  roots: string[];
}

export const isTerminal = (status: string) => status === "completed" || status === "failed";

export const parentOf = (id: string) => id.slice(0, Math.max(0, id.lastIndexOf(".")));

export const isWithin = (id: string, ancestor: string) => id === ancestor || id.startsWith(ancestor + ".");

/**
 * buildTree joins a run's recorded threads with its outstanding jobs. stopped
 * says that nothing is running the run any more.
 */
export function buildTree(
  recorded: Record<string, ThreadInfo>,
  pending: Record<string, Job>,
  stopped: boolean,
): ThreadTree {
  const threads = new Map<string, Thread>();
  for (const [id, t] of Object.entries(recorded)) {
    threads.set(id, stopped || isTerminal(t.status) ? { ...t, ended: t.last } : t);
  }
  for (const job of Object.values(pending)) {
    if (!job.thread) continue;
    const known = threads.get(job.thread);
    threads.set(
      job.thread,
      known?.end
        ? { ...known, job }
        : {
            id: job.thread,
            parent: parentOf(job.thread),
            fn: job.fn,
            status: "running",
            attempts: job.attempt + 1,
            start: job.started ?? job.since,
            end: 0,
            job,
            unrecorded: true,
          },
    );
  }
  const children = new Map<string, string[]>();
  const roots: string[] = [];
  for (const id of [...threads.keys()].sort(byId)) {
    const parent = parentOf(id);
    if (!threads.has(parent)) roots.push(id);
    else if (children.has(parent)) children.get(parent)!.push(id);
    else children.set(parent, [id]);
  }
  return { threads, children, roots };
}

/** descend lists a thread and its descendants, depth first. */
export function descend(tree: ThreadTree, id: string): string[] {
  return [id, ...(tree.children.get(id) ?? []).flatMap((child) => descend(tree, child))];
}

// A fan-out wider than this shows same-function siblings as one cluster, when
// there are at least CLUSTER_MIN of them.
const CLUSTER_OVER = 8;
const CLUSTER_MIN = 3;

export type Siblings = { kind: "thread"; id: string } | { kind: "cluster"; fn: string; ids: string[] };

/** groupSiblings folds a wide fan-out into clusters by function. */
export function groupSiblings(tree: ThreadTree, ids: string[]): Siblings[] {
  if (ids.length <= CLUSTER_OVER) return ids.map((id) => ({ kind: "thread", id }));
  const byFn = Map.groupBy(ids, (id) => tree.threads.get(id)?.fn ?? "");
  return [...byFn]
    .sort(([a], [b]) => byId(a, b))
    .flatMap(([fn, ids]): Siblings[] =>
      ids.length < CLUSTER_MIN ? ids.map((id) => ({ kind: "thread", id })) : [{ kind: "cluster", fn, ids }],
    );
}
