import { memo } from "react";
import { Section } from "../../components/Section";
import { Table } from "../../components/Table";
import { Tile } from "../../components/Tile";
import { addTrends, bytes, num, trend } from "../../lib/format";
import { useLive } from "../../live/store";
import type { StreamGroup, StreamStats, Trend } from "../../live/types";

const RATES = "1 · 5 · 15 min";

const KINDS = [
  { title: "kind" },
  { title: "streams", numeric: true },
  { title: "written", numeric: true },
  { title: "write rate", note: RATES, numeric: true },
  { title: "records", note: RATES, numeric: true },
  { title: "reads", note: RATES, numeric: true },
  { title: "open tx", numeric: true },
];

const BUSIEST = [
  { title: "stream" },
  { title: "written", numeric: true },
  { title: "write rate", note: RATES, numeric: true },
  { title: "records", numeric: true },
  { title: "reads", note: RATES, numeric: true },
  { title: "high watermark", numeric: true },
  { title: "open tx", numeric: true },
];

const IDLE: Trend = [0, 0, 0];

/** Streams is what the coordinator's own engine reads and writes. */
export function Streams() {
  const target = useLive((s) => s.status.target);
  const count = useLive((s) => s.streams?.count);
  const groups = Object.entries(useLive((s) => s.streams?.groups) ?? {}).sort(
    ([a, x], [b, y]) => y.totals.appendBytes - x.totals.appendBytes || a.localeCompare(b),
  );
  // By the steadier middle window, then by all that was ever written.
  const top = Object.entries(useLive((s) => s.streams?.top) ?? {}).sort(
    ([a, x], [b, y]) =>
      y.rate.appendBytes[1] - x.rate.appendBytes[1] ||
      y.totals.appendBytes - x.totals.appendBytes ||
      a.localeCompare(b),
  );
  if (count === undefined) {
    const why = target === "inspect" ? "Stream metrics are recorded by a live coordinator only." : "Loading…";
    return <p className="hint page">{why}</p>;
  }
  return (
    <div className="page">
      <StreamTiles groups={groups.map(([, g]) => g)} />
      <Section title="By kind">
        <Table columns={KINDS} empty={groups.length ? undefined : "no streams"}>
          {groups.map(([name, group]) => (
            <GroupRow key={name} name={name} group={group} />
          ))}
        </Table>
      </Section>
      <Section title={`Busiest streams${count > top.length ? ` · top ${top.length} of ${count}` : ""}`}>
        <Table columns={BUSIEST}>
          {top.map(([name, stats]) => (
            <StreamRow key={name} name={name} stats={stats} />
          ))}
        </Table>
      </Section>
      <p className="hint">
        Rates are averages over the last {RATES}. Streams a worker keeps on its own engine are not counted here.
      </p>
    </div>
  );
}

function StreamTiles({ groups }: { groups: StreamGroup[] }) {
  const { count, txCommit, txAbort, txRate, txMeanMs } = useLive((s) => s.streams)!;
  const total = (of: (g: StreamGroup) => number) => groups.reduce((sum, g) => sum + of(g), 0);
  const rate = (of: (g: StreamGroup) => Trend) => groups.reduce((sum, g) => addTrends(sum, of(g)), IDLE);
  const written = bytes(total((g) => g.totals.appendBytes));
  const records = trend(rate((g) => g.rate.appendRecords), num, " records/s");
  const belowFloor = total((g) => g.totals.belowFloor ?? 0);
  return (
    <div className="tiles">
      <Tile label="Streams held" value={count} note="on the coordinator's engine" />
      <Tile
        label="Writing"
        value={trend(rate((g) => g.rate.appendBytes), bytes, "/s")}
        note={`${records} · ${written} since start`}
      />
      <Tile label="Reading" value={trend(rate((g) => g.rate.readRecords), num, " rec/s")} note="read off these streams" />
      <Tile
        label="Commits"
        value={trend(txRate, num, "/s")}
        note={`${txCommit} committed · ${txAbort} aborted · open for ${num(txMeanMs)} ms on average`}
        tone={txAbort > txCommit / 10 && "warn"}
      />
      <Tile
        label="Reads below floor"
        value={belowFloor}
        note="asked for reclaimed records and skipped them"
        tone={belowFloor > 0 && "bad"}
      />
    </div>
  );
}

const GroupRow = memo(function GroupRow({ name, group }: { name: string; group: StreamGroup }) {
  const { streams, totals, rate } = group;
  return (
    <tr>
      <td className="mono">{name}</td>
      <td className="num">{streams}</td>
      <td className="num">{bytes(totals.appendBytes)}</td>
      <td className="num">{trend(rate.appendBytes, bytes, "/s")}</td>
      <td className="num">{trend(rate.appendRecords, num, "/s")}</td>
      <td className="num">{trend(rate.readRecords, num, "/s")}</td>
      <td className="num">{totals.openTx}</td>
    </tr>
  );
});

const StreamRow = memo(function StreamRow({ name, stats }: { name: string; stats: StreamStats }) {
  const { totals, rate } = stats;
  return (
    <tr>
      <td className="mono break">{name}</td>
      <td className="num">{bytes(totals.appendBytes)}</td>
      <td className="num">{trend(rate.appendBytes, bytes, "/s")}</td>
      <td className="num">{totals.appendRecords}</td>
      <td className="num">{trend(rate.readRecords, num, "/s")}</td>
      <td className="num">
        {totals.hw}
        {totals.lso !== totals.hw && <span className="hint"> lso {totals.lso}</span>}
      </td>
      <td className="num">{totals.openTx}</td>
    </tr>
  );
});
