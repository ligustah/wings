import { useSyncExternalStore } from "react";
import { merge } from "./merge";
import type { State } from "./types";

export type View = "overview" | "run" | "streams";

const RETRY_MS = 2000;

/**
 * LiveStore holds the coordinator's state for the view being looked at,
 * following it over one server-sent-events connection: the whole state first,
 * then merge patches.
 */
class LiveStore {
  state: State | undefined;
  connected = false;

  // What each view last showed, for when it is returned to.
  private seen = new Map<string, State>();
  private listeners = new Set<() => void>();

  subscribe = (listener: () => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  /** follow streams one view until the returned function is called. */
  follow(view: View, run?: string): () => void {
    const query = new URLSearchParams(run ? { view, run } : { view }).toString();
    let source: EventSource | undefined;
    let retry: number | undefined;

    const open = () => {
      source = new EventSource(`api/live?${query}`);
      source.addEventListener("state", (e) => this.set(query, JSON.parse(e.data)));
      source.addEventListener("patch", (e) => this.set(query, merge(this.state!, JSON.parse(e.data))));
      source.onerror = () => {
        this.connected = false;
        this.notify();
        // A dropped connection is retried by the browser, a refused one is not.
        if (source?.readyState === EventSource.CLOSED) retry = window.setTimeout(open, RETRY_MS);
      };
    };
    const close = () => {
      window.clearTimeout(retry);
      source?.close();
      source = undefined;
    };
    // A hidden tab follows nothing; it catches up with the whole state on return.
    const onVisibility = () => {
      close();
      if (!document.hidden) open();
    };

    const known = this.seen.get(query);
    if (known) this.state = known;
    else if (this.state) this.state = { status: this.state.status, runs: this.state.runs };
    this.notify();
    onVisibility();
    document.addEventListener("visibilitychange", onVisibility);
    return () => {
      document.removeEventListener("visibilitychange", onVisibility);
      close();
    };
  }

  private set(query: string, state: State) {
    this.state = state;
    this.seen.set(query, state);
    this.connected = true;
    this.notify();
  }

  private notify() {
    for (const listener of this.listeners) listener();
  }
}

export const live = new LiveStore();

/**
 * useLive reads part of the state and re-renders when that part changes. select
 * must return something found in the state, not something it builds.
 */
export function useLive<T>(select: (state: State) => T): T | undefined {
  return useSyncExternalStore(live.subscribe, () => (live.state ? select(live.state) : undefined));
}

export function useConnected(): boolean {
  return useSyncExternalStore(live.subscribe, () => live.connected);
}
