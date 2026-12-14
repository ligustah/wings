import { upTo } from "../lib/format";
import type { WaitSummary } from "../live/types";

/** WaitQuantiles shows a wait's median and p95, marking a p95 over a second. */
export function WaitQuantiles({ wait }: { wait?: WaitSummary }) {
  if (!wait?.n) return <>—</>;
  return (
    <>
      {upTo(wait.p50)} / <span className={wait.p95 > 1 ? "warn" : undefined}>{upTo(wait.p95)}</span>
    </>
  );
}
