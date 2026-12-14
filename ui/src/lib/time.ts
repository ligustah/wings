import { useSyncExternalStore } from "react";

const listeners = new Set<() => void>();
let timer: number | undefined;
let now = Date.now();

function subscribe(listener: () => void) {
  listeners.add(listener);
  timer ??= window.setInterval(() => {
    now = Date.now();
    for (const l of listeners) l();
  }, 1000);
  return () => {
    listeners.delete(listener);
    if (listeners.size === 0) {
      window.clearInterval(timer);
      timer = undefined;
    }
  };
}

/** useNow is the time, to the second; whoever uses it renders every second. */
export function useNow(): number {
  return useSyncExternalStore(subscribe, () => {
    if (Date.now() - now > 1500) now = Date.now(); // nobody was ticking it
    return now;
  });
}

/** earliest is the first of some times, as milliseconds. */
export function earliest(times: (string | undefined)[]): number | undefined {
  const ms = times.filter((t) => t !== undefined).map((t) => Date.parse(t));
  return ms.length ? Math.min(...ms) : undefined;
}
