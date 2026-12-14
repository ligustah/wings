import { Section } from "../../components/Section";
import { Table } from "../../components/Table";
import { ThreadChip } from "../../components/ThreadChip";
import { Tile } from "../../components/Tile";
import { WaitQuantiles } from "../../components/WaitQuantiles";
import { byteQuantiles, elapsed } from "../../lib/format";
import { useLive } from "../../live/store";

const COLUMNS = [
  { title: "placed on a worker" },
  { title: "starts", numeric: true },
  { title: "wait to start", note: "median / p95", numeric: true },
  { title: "moves", numeric: true },
  { title: "history replayed", note: "median / p95", numeric: true },
];

const FIRST = "first"; // the reason of a thread's first placement
const MOST_MOVED = 12;

/** Moves is how threads changed machines over the window, and why. */
export function Moves() {
  const threads = useLive((s) => s.sched?.threads);
  if (!threads) return null;
  const { moves = {}, startWaits = {}, moveBytes = {}, movesPerJob: perJob } = threads;
  const byCount = Object.entries(moves).sort(([, a], [, b]) => b - a);
  const total = byCount.reduce((sum, [, n]) => sum + n, 0);
  const reasons = [...new Set([FIRST, ...Object.keys(startWaits).sort(), ...Object.keys(moves)])].filter(
    (r) => startWaits[r] || moves[r],
  );
  return (
    <Section title={`Moves between machines · last ${elapsed(threads.windowMs)}`}>
      <div className="tiles">
        <Tile
          label="Moves"
          value={total}
          note={byCount.map(([reason, n]) => `${n} ${reason}`).join(" · ") || "no thread changed machines"}
        />
        <Tile
          label="Moves per thread"
          value={perJob.n ? `≤${Math.round(perJob.p95)}` : "—"}
          note={perJob.n ? `p95 of ${perJob.n} finished · median ≤${Math.round(perJob.p50)}` : "no thread finished yet"}
        />
      </div>
      {reasons.length > 0 && (
        <Table columns={COLUMNS}>
          {reasons.map((reason) => (
            <tr key={reason}>
              <td>{reason === FIRST ? "first dispatch" : `after a move: ${reason}`}</td>
              <td className="num">{startWaits[reason]?.n ?? "—"}</td>
              <td className="num">
                <WaitQuantiles wait={startWaits[reason]} />
              </td>
              <td className="num">{moves[reason] ?? "—"}</td>
              <td className="num">{reason !== FIRST && byteQuantiles(moveBytes[reason])}</td>
            </tr>
          ))}
        </Table>
      )}
      <MostMoved />
    </Section>
  );
}

function MostMoved() {
  const movers = Object.entries(useLive((s) => s.pending) ?? {})
    .filter(([, job]) => job.moves)
    .sort(([, a], [, b]) => b.moves! - a.moves!)
    .slice(0, MOST_MOVED);
  if (!movers.length) return null;
  return (
    <div className="chips most-moved">
      <span className="small">moved most:</span>
      {movers.map(([id, job]) => (
        <ThreadChip key={id} id={id} job={job} />
      ))}
    </div>
  );
}
