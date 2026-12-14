import type { EventView } from "../history/api";

/** A call, from where it was made to where it returned. */
export interface Span {
  /** Undefined when it was made before the events at hand. */
  start?: number;
  /** Undefined while it runs. */
  end?: number;
  event: EventView;
  name: string;
}

/** Events too close together to tell apart; often just one. */
export interface Mark {
  /** The events' kind, or "mixed". */
  kind: string;
  start: number;
  end: number;
  events: EventView[];
}

/**
 * spansOf pairs a thread's calls with their returns. A call blocks its thread
 * until it returns, so they nest.
 */
export function spansOf(events: EventView[]): Span[] {
  const spans: Span[] = [];
  const open: EventView[] = [];
  for (const event of events) {
    if (event.kind === "call") open.push(event);
    if (event.kind !== "return") continue;
    const call = open.pop();
    spans.push({
      start: call && Date.parse(call.at),
      end: Date.parse(event.at),
      event,
      name: call?.detail ?? "call",
    });
  }
  for (const call of open) spans.push({ start: Date.parse(call.at), event: call, name: call.detail ?? "call" });
  return spans;
}

/**
 * marksOf gathers the events that are points in time, joining those within
 * width milliseconds. One with an error always stands alone.
 */
export function marksOf(events: EventView[], width: number): Mark[] {
  const marks: Mark[] = [];
  for (const event of events) {
    if (event.kind === "call" || event.kind === "return") continue;
    const at = Date.parse(event.at);
    const last = marks.at(-1);
    if (last && at - last.start <= width && !event.error && !last.events[0]!.error) {
      last.events.push(event);
      last.end = at;
      if (last.kind !== event.kind) last.kind = "mixed";
    } else {
      marks.push({ kind: event.kind, start: at, end: at, events: [event] });
    }
  }
  return marks;
}

/** A row of the event list: consecutive events of one kind on one channel. */
export interface EventGroup {
  kind: string;
  channel: string;
  events: EventView[];
}

export function groupEvents(events: EventView[]): EventGroup[] {
  const groups: EventGroup[] = [];
  for (const event of events) {
    const channel = channelOf(event);
    const last = groups.at(-1);
    if (last && last.kind === event.kind && last.channel === channel && !event.error && !last.events.at(-1)!.error) {
      last.events.push(event);
    } else {
      groups.push({ kind: event.kind, channel, events: [event] });
    }
  }
  return groups;
}

/** countKinds says how many events there are of each kind: "3 fork, 2 join". */
export function countKinds(events: EventView[]): string {
  const byKind = Map.groupBy(events, (e) => e.kind);
  return [...byKind].map(([kind, es]) => `${es.length} ${kind}`).join(", ");
}

function channelOf(event: EventView): string {
  if (event.kind !== "send" && event.kind !== "recv") return "";
  return /^(?:close\s+)?([^\s#]+)/.exec(event.detail ?? "")?.[1] ?? "";
}
