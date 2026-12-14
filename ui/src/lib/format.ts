import type { Trend, WaitSummary } from "../live/types";

export const pct = (share: number) => Math.round(100 * share) + "%";
export const num = (x: number) => (x >= 10 ? String(Math.round(x)) : x.toFixed(1));
export const usd = (x: number, digits = 2) => "$" + x.toFixed(digits);
export const plural = (n: number, noun: string) => `${n} ${noun}${n === 1 ? "" : "s"}`;

export function bytes(b: number): string {
  const units = ["B", "KB", "MB", "GB", "TB"];
  let i = 0;
  while (b >= 1024 && i < units.length - 1) {
    b /= 1024;
    i++;
  }
  return (i ? b.toFixed(b >= 100 ? 0 : 1) : Math.round(b)) + " " + units[i];
}

/** duration renders milliseconds, to the precision their size deserves. */
export function duration(ms: number): string {
  if (ms < 1) return "<1ms";
  if (ms < 1000) return Math.round(ms) + "ms";
  if (ms < 60_000) return (ms / 1000).toFixed(ms < 10_000 ? 2 : 1) + "s";
  const s = Math.round(ms / 1000);
  if (s < 3600) return `${Math.floor(s / 60)}m ${s % 60}s`;
  return `${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m`;
}

/** elapsed is duration in whole seconds, for one that is still running. */
export const elapsed = (ms: number) => (ms < 60_000 ? Math.floor(Math.max(0, ms) / 1000) + "s" : duration(ms));

/** upTo renders a histogram quantile, the upper bound of its bucket, in seconds. */
export const upTo = (s: number) => (s < 0.001 ? "<1ms" : "≤" + duration(1000 * s));

/** trend renders a rate's 1 · 5 · 15 minute averages, or a dash while idle. */
export const trend = (t: Trend | undefined, format: (x: number) => string, unit: string) =>
  t?.some((x) => x >= 0.05) ? t.map(format).join(" · ") + unit : "—";

export const addTrends = (a: Trend, b: Trend): Trend => [a[0] + b[0], a[1] + b[1], a[2] + b[2]];

export const byteQuantiles = (w: WaitSummary | undefined) =>
  w?.n ? `≤${bytes(w.p50)} / ≤${bytes(w.p95)}` : "—";

/** byId orders ids so that main.2 precedes main.10. */
export const byId = new Intl.Collator(undefined, { numeric: true }).compare;
