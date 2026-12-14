import { type PointerEvent, useMemo, useState } from "react";
import { elapsed } from "../../lib/format";
import type { Sample } from "../../live/types";

const WIDTH = 1000;
const HEIGHT = 120;
const PAD = 4;

/** UsageChart plots the threads running against the slots there were for them. */
export function UsageChart({ series }: { series: Record<string, Sample> }) {
  const [pointer, setPointer] = useState<number>(); // from 0 to 1 across the plot
  const { times, samples, start, span, top, running, slots } = useMemo(() => layout(series), [series]);

  const onPointerMove = (e: PointerEvent) => {
    const box = e.currentTarget.getBoundingClientRect();
    setPointer(Math.min(1, Math.max(0, (e.clientX - box.left) / box.width)));
  };
  const picked = pointer === undefined ? undefined : nearest(times, start + pointer * span);

  return (
    <figure className="chart">
      <figcaption>Threads running {slots && <span className="hint">against slots (dashed)</span>}</figcaption>
      <div className="y-axis">
        <span>{top}</span>
        <span>0</span>
      </div>
      <div className="plot" onPointerMove={onPointerMove} onPointerLeave={() => setPointer(undefined)}>
        <svg viewBox={`0 0 ${WIDTH} ${HEIGHT}`} preserveAspectRatio="none" width="100%" height={HEIGHT}>
          {[PAD, HEIGHT / 2, HEIGHT - PAD].map((y) => (
            <line key={y} x1="0" x2={WIDTH} y1={y} y2={y} />
          ))}
          {slots && <path className="slots" d={slots} />}
          <path className="running" d={running} />
        </svg>
        {picked !== undefined && (
          <Reading x={(times[picked]! - start) / span} time={times[picked]!} sample={samples[picked]!} />
        )}
      </div>
      <div className="x-axis">
        <span>{elapsed(span)} ago</span>
        <span>now</span>
      </div>
    </figure>
  );
}

function Reading({ x, time, sample }: { x: number; time: number; sample: Sample }) {
  const { running, blocked, queued, unplaced = 0 } = sample.total;
  return (
    <>
      <div className="crosshair" style={{ left: `${100 * x}%` }} />
      <div className="reading" style={x > 0.5 ? { right: `${100 * (1 - x)}%` } : { left: `${100 * x}%` }}>
        <div className="small mono">{new Date(time).toLocaleTimeString()}</div>
        <div>
          running <b>{running}</b>
          {sample.slots > 0 && ` / ${sample.slots} slots`}
        </div>
        <div>
          blocked <b>{blocked}</b> · queued <b>{queued}</b> · unplaced <b>{unplaced}</b>
        </div>
        {sample.misplaced > 0 && (
          <div>
            misplaced <b>{sample.misplaced}</b>
          </div>
        )}
      </div>
    </>
  );
}

function layout(series: Record<string, Sample>) {
  const times = Object.keys(series).map(Number);
  const samples = Object.values(series);
  const start = times[0]!;
  const span = Math.max(1, times.at(-1)! - start);
  const top = Math.max(1, ...samples.map((s) => Math.max(s.slots, s.total.running)));
  const line = (value: (s: Sample) => number) => {
    const points = samples.map((s, i) => {
      const x = (WIDTH * (times[i]! - start)) / span;
      const y = HEIGHT - PAD - ((HEIGHT - 2 * PAD) * value(s)) / top;
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    });
    return "M" + points.join("L");
  };
  return {
    times,
    samples,
    start,
    span,
    top,
    running: line((s) => s.total.running),
    slots: samples.some((s) => s.slots > 0) ? line((s) => s.slots) : undefined,
  };
}

function nearest(times: number[], t: number): number {
  let best = 0;
  times.forEach((time, i) => {
    if (Math.abs(time - t) < Math.abs(times[best]! - t)) best = i;
  });
  return best;
}
