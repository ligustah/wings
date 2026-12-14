import { elapsed } from "../lib/format";
import { useNow } from "../lib/time";

/** Elapsed counts up from since, or is the time from since to until. */
export function Elapsed({ since, until }: { since: string | number; until?: string }) {
  return until ? <>{elapsed(Date.parse(until) - ms(since))}</> : <Ticking since={ms(since)} />;
}

function Ticking({ since }: { since: number }) {
  return <>{elapsed(useNow() - since)}</>;
}

const ms = (t: string | number) => (typeof t === "number" ? t : Date.parse(t));
