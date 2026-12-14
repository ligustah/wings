import { Section } from "../../components/Section";
import { Table } from "../../components/Table";
import { duration, num } from "../../lib/format";
import { useLive } from "../../live/store";

const COLUMNS = [
  { title: "function" },
  { title: "running", numeric: true },
  { title: "blocked", numeric: true },
  { title: "waiting", numeric: true },
  { title: "finished", numeric: true },
  { title: "run time", note: "median / p95", numeric: true },
];

/** Functions is how many threads of each function there were, on average. */
export function Functions() {
  const funcs = Object.entries(useLive((s) => s.sched?.funcs) ?? {}).sort(([a], [b]) => a.localeCompare(b));
  if (!funcs.length) return null;
  return (
    <Section title="Functions · mean over the last 10 min">
      <Table columns={COLUMNS}>
        {funcs.map(([fn, f]) => (
          <tr key={fn}>
            <td>
              <b>{fn}</b>
            </td>
            <td className="num">{num(f.running)}</td>
            <td className="num">{num(f.blocked)}</td>
            <td className="num">{num(f.queued + f.unplaced)}</td>
            <td className="num">{f.runs.n || "—"}</td>
            <td className="num">{f.runs.n ? `${duration(f.runs.p50Ms)} / ${duration(f.runs.p95Ms)}` : "—"}</td>
          </tr>
        ))}
      </Table>
    </Section>
  );
}
