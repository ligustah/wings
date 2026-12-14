import { Section } from "../../components/Section";
import { Tile } from "../../components/Tile";
import { duration, elapsed, num, pct } from "../../lib/format";
import { useLive } from "../../live/store";
import type { Sample } from "../../live/types";
import { UsageChart } from "./UsageChart";

const mean = (xs: number[]) => (xs.length ? xs.reduce((a, b) => a + b, 0) / xs.length : 0);

/** Efficiency is how well the cluster kept its slots busy over the window. */
export function Efficiency() {
  const series = useLive((s) => s.sched?.series) ?? {};
  const samples = Object.values(series);
  if (samples.length < 2) {
    return (
      <Section title="Efficiency">
        <p className="hint">Collecting samples…</p>
      </Section>
    );
  }
  const times = Object.keys(series).map(Number);
  return (
    <Section title={`Efficiency · last ${elapsed(times.at(-1)! - times[0]!)}`}>
      <div className="tiles">
        <SlotTiles samples={samples} />
        <StartWaitTile />
      </div>
      <UsageChart series={series} />
    </Section>
  );
}

function SlotTiles({ samples }: { samples: Sample[] }) {
  const workers = Object.values(useLive((s) => s.sched?.workers) ?? {});
  const running = mean(samples.map((s) => s.total.running));
  const slots = mean(samples.map((s) => s.slots));
  const blocked = mean(samples.map((s) => s.total.blocked));
  const misplaced = mean(samples.map((s) => s.misplaced));
  const idle = mean(workers.map((w) => w.idle));
  return (
    <>
      <Tile
        label="Utilization"
        value={slots ? pct(running / slots) : num(running)}
        note={slots ? `${num(running)} of ${num(slots)} slots running, on average` : "threads running, on average"}
        tone={slots > 0 && running / slots < 0.5 && "warn"}
      />
      <Tile label="Idle" value={pct(idle)} note="of the time a worker had nothing to run" tone={idle > 0.3 && "warn"} />
      <Tile
        label="Misplaced"
        value={num(misplaced)}
        note="queued on a full worker while another had a free slot"
        tone={misplaced >= 0.5 && "warn"}
      />
      <Tile
        label="Blocked share"
        value={running + blocked ? pct(blocked / (running + blocked)) : "—"}
        note="of the threads on workers, waiting on a channel or call"
      />
    </>
  );
}

function StartWaitTile() {
  const waits = useLive((s) => s.sched?.waits);
  if (!waits?.n) return <Tile label="Start wait" value="—" note="no starts yet" />;
  return (
    <Tile
      label="Start wait"
      value={duration(waits.p50Ms)}
      note={`median of ${waits.n} starts · p95 ${duration(waits.p95Ms)} · max ${duration(waits.maxMs)}`}
      tone={waits.p95Ms > 30_000 && "warn"}
    />
  );
}
