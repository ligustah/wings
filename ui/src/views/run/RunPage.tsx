import { useMemo, useState } from "react";
import { HistoryStore } from "../../history/store";
import { plural } from "../../lib/format";
import { buildTree, type ThreadTree } from "../../lib/threads";
import { useLive } from "../../live/store";
import { ForkTree } from "./ForkTree";
import { ThreadPane } from "./ThreadPane";

/** RunPage is one run: the tree of its threads over the history of one of them. */
export function RunPage({ run, thread }: { run: string; thread?: string }) {
  const recorded = useLive((s) => s.run?.threads);
  const pending = useLive((s) => s.pending);
  const error = useLive((s) => s.error);
  const stopped = useLive((s) => s.status.target) === "inspect";
  const tree = useMemo(() => buildTree(recorded ?? {}, pending ?? {}, stopped), [recorded, pending, stopped]);
  const [history] = useState(() => new HistoryStore(run));

  const selected = tree.threads.get(thread ?? "") ?? tree.threads.get(tree.roots[0] ?? "");
  if (!selected) {
    return <p className="hint page">{error ?? (recorded ? "Nothing is recorded of this run." : "Loading…")}</p>;
  }
  return (
    <div className="run-page">
      <div className="run-title">
        <h2 className="mono">{run}</h2>
        <span className="hint">{describe(tree)}</span>
      </div>
      <ForkTree tree={tree} run={run} selected={selected.id} />
      <ThreadPane key={selected.id} tree={tree} run={run} thread={selected} history={history} />
    </div>
  );
}

function describe(tree: ThreadTree): string {
  const statuses = [...tree.threads.values()].map((t) => t.status);
  const completed = statuses.filter((s) => s === "completed").length;
  const failed = statuses.filter((s) => s === "failed").length;
  const live = statuses.length - completed - failed;
  return [
    plural(statuses.length, "thread"),
    live && `${live} live`,
    completed && `${completed} completed`,
    failed && `${failed} failed`,
  ]
    .filter(Boolean)
    .join(" · ");
}
