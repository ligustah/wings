import { memo, useState } from "react";
import { Badge } from "../../components/Badge";
import { Elapsed } from "../../components/Elapsed";
import { JobReport } from "../../components/JobReport";
import { elapsed } from "../../lib/format";
import { groupSiblings, isTerminal, isWithin, type Siblings, type Thread, type ThreadTree } from "../../lib/threads";
import { earliest } from "../../lib/time";
import { routeHref } from "../../route";

interface ForkTreeProps {
  tree: ThreadTree;
  run: string;
  selected: string;
}

/** ForkTree draws a run's threads, each above the ones it forked. */
export function ForkTree({ tree, run, selected }: ForkTreeProps) {
  return (
    <div className="diagram">
      <ul className="tree">
        {tree.roots.map((id) => (
          <Node key={id} tree={tree} run={run} selected={selected} id={id} />
        ))}
      </ul>
    </div>
  );
}

function Node({ id, ...props }: ForkTreeProps & { id: string }) {
  const { tree, run, selected } = props;
  const groups = groupSiblings(tree, tree.children.get(id) ?? []);
  return (
    <li>
      <ThreadBox thread={tree.threads.get(id)!} run={run} selected={id === selected} />
      {groups.length > 0 && (
        <ul>
          {groups.map((g) =>
            g.kind === "thread" ? (
              <Node key={g.id} {...props} id={g.id} />
            ) : (
              <Cluster key={`cluster ${g.fn}`} {...props} cluster={g} />
            ),
          )}
        </ul>
      )}
    </li>
  );
}

/** Cluster stands for many siblings; of those it hides, the one selected shows. */
function Cluster({ cluster, ...props }: ForkTreeProps & { cluster: Extract<Siblings, { kind: "cluster" }> }) {
  const [open, setOpen] = useState(false);
  const { tree, selected } = props;
  const shown = open ? cluster.ids : cluster.ids.filter((id) => isWithin(selected, id));
  return (
    <>
      <li>
        <button className="box cluster" aria-expanded={open} onClick={() => setOpen(!open)}>
          <ClusterSummary fn={cluster.fn} threads={cluster.ids.map((id) => tree.threads.get(id)!)} />
          <div className="small">{open ? "▾ collapse" : "▸ expand"}</div>
        </button>
      </li>
      {shown.map((id) => (
        <Node key={id} {...props} id={id} />
      ))}
    </>
  );
}

function ClusterSummary({ fn, threads }: { fn: string; threads: Thread[] }) {
  const completed = threads.filter((t) => t.status === "completed");
  const failed = threads.filter((t) => t.status === "failed");
  const live = threads.filter((t) => !isTerminal(t.status));
  const longest = earliest(live.map((t) => (t.ended ? undefined : t.start)));
  const took = completed.map((t) => Date.parse(t.last ?? "") - Date.parse(t.start ?? "")).filter((ms) => ms >= 0);
  const mean = took.reduce((a, b) => a + b, 0) / took.length;
  return (
    <>
      <div className="box-id">
        ×{threads.length} {fn || "threads"}
      </div>
      <div className="small">
        {[
          live.length && `${live.length} live`,
          completed.length && `${completed.length} completed`,
          failed.length && `${failed.length} failed`,
        ]
          .filter(Boolean)
          .join(" · ")}
      </div>
      <div className="bars">
        {completed.length > 0 && <i className="completed" style={{ flex: completed.length }} />}
        {live.length > 0 && <i className="running" style={{ flex: live.length }} />}
        {failed.length > 0 && <i className="failed" style={{ flex: failed.length }} />}
      </div>
      <div className="small">
        {took.length > 0 && `took ${elapsed(mean)} on average`}
        {took.length > 0 && longest && " · "}
        {longest && (
          <>
            longest live <Elapsed since={longest} />
          </>
        )}
      </div>
    </>
  );
}

const ThreadBox = memo(function ThreadBox({ thread, run, selected }: { thread: Thread; run: string; selected: boolean }) {
  const { id, fn, status, attempts, start, ended } = thread;
  const job = isTerminal(status) ? undefined : thread.job;
  return (
    <a
      className={`box ${status} ${selected ? "selected" : ""}`}
      href={routeHref({ view: "run", run, thread: id })}
      aria-current={selected}
    >
      <div className="box-id">{id}</div>
      {fn && <div className="small">{fn}</div>}
      <div className="box-state">
        <Badge state={job?.state ?? status} />
        {attempts > 1 && <span className="warn small">⟳{attempts}</span>}
      </div>
      <div className="small mono">
        {start && <Elapsed since={start} until={ended} />}
        {job?.worker && ` · ${job.worker}`}
      </div>
      {job && <JobReport job={job} />}
    </a>
  );
});
