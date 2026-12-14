import { useEffect, useSyncExternalStore } from "react";
import type { Thread } from "../lib/threads";
import { type EventView, fetchEvents } from "./api";

/** What has been read of a thread's history: everything from one offset on. */
export interface EventLog {
  events: EventView[];
  from: number;
  next: number;
  loading: boolean;
  error?: string;
}

const EMPTY: EventLog = { events: [], from: 0, next: 0, loading: false };

// Offsets read at a time: of the thread looked at, and of the threads under it.
const PAGE = 2000;
const PAGE_UNDER = 200;

/** HistoryStore reads the histories of one run's threads, newest events first. */
export class HistoryStore {
  private logs: ReadonlyMap<string, EventLog> = new Map();
  private listeners = new Set<() => void>();

  constructor(private run: string) {}

  subscribe = (listener: () => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  snapshot = () => this.logs;

  /** sync reads what is missing of a thread whose history now ends at end. */
  sync(id: string, end: number, selected: boolean) {
    const log = this.logs.get(id);
    if (log?.loading || log?.error) return;
    if (!log || end < log.next) {
      // Not read yet, or begun anew by an attempt on another worker.
      if (end > 0) this.load(id, EMPTY, { before: end }, selected ? PAGE : PAGE_UNDER);
    } else if (end > log.next) {
      this.load(id, log, { from: log.next }, PAGE, end);
    }
  }

  /** retry forgets a thread that could not be read, so that it is read again. */
  retry(id: string) {
    const logs = new Map(this.logs);
    logs.delete(id);
    this.publish(logs);
  }

  /** earlier reads on towards the beginning, in ever larger steps. */
  earlier(id: string) {
    const log = this.logs.get(id);
    if (!log || log.loading || log.from === 0) return;
    this.load(id, log, { before: log.from }, Math.max(PAGE, log.next - log.from));
  }

  private async load(
    id: string,
    log: EventLog,
    where: { from: number } | { before: number },
    limit: number,
    end = 0,
  ) {
    this.set(id, { ...log, loading: true });
    try {
      const page = await fetchEvents(this.run, id, where, limit);
      const events = page.events ?? [];
      if ("from" in where) {
        // Offsets up to end that held no event are read too.
        const next = page.done ? Math.max(page.next, end) : page.next;
        this.set(id, { ...log, events: [...log.events, ...events], next, loading: false });
      } else {
        const next = log === EMPTY ? page.next : log.next;
        this.set(id, { events: [...events, ...log.events], from: page.from, next, loading: false });
      }
    } catch (e) {
      this.set(id, { ...log, loading: false, error: (e as Error).message });
    }
  }

  private set(id: string, log: EventLog) {
    this.publish(new Map(this.logs).set(id, log));
  }

  private publish(logs: ReadonlyMap<string, EventLog>) {
    this.logs = logs;
    for (const listener of this.listeners) listener();
  }
}

/** useHistory keeps the logs of some threads read up to their latest events. */
export function useHistory(store: HistoryStore, threads: Thread[], selected: string): ReadonlyMap<string, EventLog> {
  const logs = useSyncExternalStore(store.subscribe, store.snapshot);
  useEffect(() => {
    for (const t of threads) if (!t.unrecorded) store.sync(t.id, t.end, t.id === selected);
  }, [store, threads, selected, logs]);
  return logs;
}
