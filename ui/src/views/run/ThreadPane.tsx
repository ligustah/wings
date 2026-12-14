import { useMemo, useState } from "react";
import { Badge } from "../../components/Badge";
import { type EventLog, type HistoryStore, useHistory } from "../../history/store";
import { descend, isTerminal, type Thread, type ThreadTree } from "../../lib/threads";
import { countKinds } from "../../lib/timeline";
import { EventList } from "./EventList";
import { Timeline } from "./Timeline";

// The timeline shows at most this many threads at once.
const MAX_LANES = 60;

interface ThreadPaneProps {
  tree: ThreadTree;
  run: string;
  thread: Thread;
  history: HistoryStore;
}

/** ThreadPane is one thread's history, as a timeline or as a list. */
export function ThreadPane({ tree, run, thread, history }: ThreadPaneProps) {
  const [view, setView] = useState<"timeline" | "list">("timeline");
  const log = useHistory(history, useMemo(() => [thread], [thread]), thread.id).get(thread.id);
  const ready = log ? log.events.length > 0 || !log.loading : thread.unrecorded || thread.end === 0;

  return (
    <div className="thread">
      <div className="thread-title">
        <h3 className="mono">{thread.id}</h3>
        <span className="hint">{thread.fn}</span>
        <Badge state={isTerminal(thread.status) ? thread.status : (thread.job?.state ?? thread.status)} />
        {thread.attempts > 1 && <span className="warn">⟳ attempt {thread.attempts}</span>}
        <div className="tabs">
          <button className={view === "timeline" ? "on" : undefined} onClick={() => setView("timeline")}>
            Timeline
          </button>
          <button className={view === "list" ? "on" : undefined} onClick={() => setView("list")}>
            Events
          </button>
        </div>
        {log && <Counts log={log} />}
      </div>
      {thread.unrecorded && (
        <p className="hint">Its history is still on the worker running it; events show here once they are committed.</p>
      )}
      {log?.error && (
        <p className="bad">
          Could not read its history: {log.error} <button onClick={() => history.retry(thread.id)}>Retry</button>
        </p>
      )}
      {!ready && <p className="hint">Loading…</p>}
      {ready && view === "timeline" && <Lanes tree={tree} run={run} thread={thread} history={history} log={log} />}
      {ready && view === "list" && log && <EventList log={log} run={run} tree={tree} />}
      {log && log.from > 0 && (
        <button className="more" disabled={log.loading} onClick={() => history.earlier(thread.id)}>
          {log.loading ? "Loading…" : "Load earlier events"}
        </button>
      )}
    </div>
  );
}

function Counts({ log }: { log: EventLog }) {
  const counts = useMemo(() => countKinds(log.events), [log.events]);
  return (
    <span className="small mono counts">
      {log.from > 0 ? "latest " : ""}
      {log.events.length} events{counts && `: ${counts}`}
    </span>
  );
}

interface LanesProps extends ThreadPaneProps {
  log?: EventLog;
}

/** Lanes picks the threads to draw under the one selected, and reads them. */
function Lanes({ tree, run, thread, history, log }: LanesProps) {
  // Only so far back as the selected thread's events go, unless they go all the way.
  const oldest = log && log.from > 0 ? log.events[0]?.at : undefined;
  const { lanes, more } = useMemo(() => {
    const since = oldest ? Date.parse(oldest) : 0;
    const within = descend(tree, thread.id)
      .map((id) => tree.threads.get(id)!)
      .filter((t) => t.id === thread.id || !t.ended || Date.parse(t.ended) >= since);
    return { lanes: within.slice(0, MAX_LANES), more: Math.max(0, within.length - MAX_LANES) };
  }, [tree, thread.id, oldest]);
  const logs = useHistory(history, lanes, thread.id);
  return (
    <>
      <Timeline lanes={lanes} logs={logs} since={oldest} run={run} selected={thread.id} />
      {more > 0 && <p className="hint">{more} more threads are not shown; select one above to see it.</p>}
    </>
  );
}
