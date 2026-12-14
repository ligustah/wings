import { useEffect, useState } from "react";
import { Badge } from "./components/Badge";
import { live, useConnected, useLive, type View } from "./live/store";
import { routeHref, type Route, useRoute } from "./route";
import { Overview } from "./views/overview/Overview";
import { RunPage } from "./views/run/RunPage";
import { Streams } from "./views/streams/Streams";

const TABS: { view: View; label: string }[] = [
  { view: "overview", label: "Overview" },
  { view: "run", label: "Run" },
  { view: "streams", label: "Streams" },
];

export function App() {
  const route = useRoute();
  const { view, run } = route;
  useEffect(() => live.follow(view, run), [view, run]);

  // The Run tab goes back to the run last looked at.
  const [lastRun, setLastRun] = useState<Route>();
  if (run && route !== lastRun) setLastRun(route);

  return (
    <>
      <Header view={view} lastRun={lastRun} />
      <main>
        <Runs selected={run} />
        {view === "overview" && <Overview />}
        {view === "streams" && <Streams />}
        {view === "run" &&
          (run ? (
            <RunPage key={run} run={run} thread={route.thread} />
          ) : (
            <p className="hint page">Select a run to see its threads and their timelines.</p>
          ))}
      </main>
    </>
  );
}

function Header({ view, lastRun }: { view: View; lastRun?: Route }) {
  const target = useLive((s) => s.status.target);
  const dir = useLive((s) => s.status.dir);
  const runs = Object.keys(useLive((s) => s.runs) ?? {});
  const connected = useConnected();
  const runTab: Route = lastRun ?? { view: "run", run: runs.length === 1 ? runs[0] : undefined };
  return (
    <header>
      <h1>wings</h1>
      <nav className="tabs">
        {TABS.map((tab) => (
          <a
            key={tab.view}
            href={routeHref(tab.view === "run" ? runTab : { view: tab.view })}
            className={tab.view === view ? "on" : undefined}
          >
            {tab.label}
          </a>
        ))}
      </nav>
      {target && (
        <>
          <span className="pill">
            target <b>{target}</b>
          </span>
          <span className="pill">
            dir <b>{dir}</b>
          </span>
        </>
      )}
      {!connected && <span className="pill warn">{target ? "disconnected, retrying" : "connecting"}</span>}
    </header>
  );
}

function Runs({ selected }: { selected?: string }) {
  const runs = useLive((s) => s.runs);
  const error = useLive((s) => s.error);
  const names = Object.keys(runs ?? {}).sort();
  return (
    <aside>
      <h2 className="section-title">Runs</h2>
      {names.map((run) => (
        <a key={run} className={`run ${run === selected ? "on" : ""}`} href={routeHref({ view: "run", run })}>
          <span className="mono break">{run}</span>
          <Badge state={runs![run]!} />
        </a>
      ))}
      {error ? <p className="hint">{error}</p> : runs && !names.length && <p className="hint">No runs recorded.</p>}
    </aside>
  );
}
