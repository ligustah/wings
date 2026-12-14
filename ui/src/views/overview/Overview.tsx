import { useLive } from "../../live/store";
import { Efficiency } from "./Efficiency";
import { Functions } from "./Functions";
import { Moves } from "./Moves";
import { Outstanding } from "./Outstanding";
import { Summary } from "./Summary";
import { WorkerMetrics } from "./WorkerMetrics";
import { Workers } from "./Workers";

/** Overview is the whole cluster: its workers and what they are doing. */
export function Overview() {
  const target = useLive((s) => s.status.target);
  const loaded = useLive((s) => s.sched !== undefined);
  if (target === "inspect") {
    return <p className="hint page">This is a stopped run's data: no workers, nothing outstanding. Select a run.</p>;
  }
  if (!loaded) return <p className="hint page">Loading…</p>;
  return (
    <div className="page">
      <Summary />
      <Efficiency />
      <Workers />
      <Outstanding />
      <Functions />
      <Moves />
      <WorkerMetrics />
    </div>
  );
}
