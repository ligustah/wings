import { memo } from "react";

const WIDTH = 80;
const HEIGHT = 18;

/** Sparkline draws shares from 0 to 1, oldest first. */
export const Sparkline = memo(function Sparkline({ values }: { values: Record<string, number> }) {
  const ys = Object.values(values);
  if (ys.length < 2) return null;
  const points = ys.map((v, i) => {
    const x = (WIDTH * i) / (ys.length - 1);
    const y = HEIGHT - 1 - (HEIGHT - 3) * Math.min(1, v);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });
  return (
    <svg className="spark" viewBox={`0 0 ${WIDTH} ${HEIGHT}`} width={WIDTH} height={HEIGHT}>
      <line x1="0" x2={WIDTH} y1="2" y2="2" />
      <polyline points={points.join(" ")} />
    </svg>
  );
});
