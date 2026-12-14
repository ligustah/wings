import { memo, type ReactNode } from "react";
import { Section } from "../../components/Section";
import { Table } from "../../components/Table";
import { WaitQuantiles } from "../../components/WaitQuantiles";
import { byId, bytes, duration, num, pct, trend, upTo } from "../../lib/format";
import { useLive } from "../../live/store";
import type { WorkerMetrics as Metrics } from "../../live/types";

const COLUMNS = [
  { title: "worker" },
  { title: "waiting for a slot", note: "not started / woken", numeric: true },
  { title: "slot wait to start", note: "median / p95", numeric: true },
  { title: "slot wait to resume", note: "median / p95", numeric: true },
  { title: "CPU wait p99", note: "Go scheduler", numeric: true },
  { title: "GC CPU", numeric: true },
  { title: "stream writes", numeric: true },
  { title: "transactions", numeric: true },
];

/** WorkerMetrics is what each worker measures of itself. */
export function WorkerMetrics() {
  const workers = useLive((s) => s.workers) ?? {};
  const ids = Object.keys(workers)
    .filter((id) => workers[id]!.metrics && !workers[id]!.dead)
    .sort(byId);
  if (!ids.length) return null;
  return (
    <Section title="Worker metrics · waits over the latest 5s, rates over 1 · 5 · 15 min">
      <Table columns={COLUMNS}>
        {ids.map((id) => (
          <MetricsRow key={id} id={id} metrics={workers[id]!.metrics!} />
        ))}
      </Table>
    </Section>
  );
}

const MetricsRow = memo(function MetricsRow({ id, metrics: m }: { id: string; metrics: Metrics }) {
  const t = m.trends;
  return (
    <tr>
      <td className="mono">{id}</td>
      <td className="num">
        <WarnIf when={m.queued + m.ready > 0}>
          {m.queued} / {m.ready}
        </WarnIf>
        {m.oldestWait > 0 && <div className="small">oldest {duration(1000 * m.oldestWait)}</div>}
      </td>
      <td className="num">
        <WaitQuantiles wait={m.slotWait} />
        <div className="small">{trend(t?.slotTakes, num, " takes/s")}</div>
      </td>
      <td className="num">
        <WaitQuantiles wait={m.resumeWait} />
      </td>
      <td className="num">{m.schedP99 ? <WarnIf when={m.schedP99 > 0.01}>{upTo(m.schedP99)}</WarnIf> : "—"}</td>
      <td className="num">
        <WarnIf when={m.gcShare > 0.25}>{pct(m.gcShare)}</WarnIf>
        <div className="small">{trend(t?.allocRate, bytes, "/s allocated")}</div>
      </td>
      <td className="num">
        {trend(t?.appendRate, bytes, "/s")}
        <div className="small">{trend(t?.readRate, num, " reads/s")}</div>
      </td>
      <td className="num">
        {trend(t?.txRate, num, "/s")}
        {m.txRate > 0 && ` · p95 ${upTo(m.txP95)}`}
        {t?.txAbortRate.some((x) => x >= 0.05) && (
          <span className="warn"> · {trend(t.txAbortRate, num, "/s aborted")}</span>
        )}
        <div className="small">{m.openTx} open</div>
      </td>
    </tr>
  );
});

function WarnIf({ when, children }: { when: boolean; children: ReactNode }) {
  return when ? <span className="warn">{children}</span> : <>{children}</>;
}
