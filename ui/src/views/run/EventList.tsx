import { memo, useMemo, useState } from "react";
import type { EventView } from "../../history/api";
import type { EventLog } from "../../history/store";
import type { ThreadTree } from "../../lib/threads";
import { type EventGroup, groupEvents } from "../../lib/timeline";
import { routeHref } from "../../route";

// Rows drawn at first, and added each time more are asked for.
const ROWS = 200;

interface EventListProps {
  log: EventLog;
  run: string;
  tree: ThreadTree;
}

/** EventList is a thread's events, latest first. */
export function EventList({ log, run, tree }: EventListProps) {
  const groups = useMemo(() => groupEvents(log.events).reverse(), [log.events]);
  const [rows, setRows] = useState(ROWS);
  if (!groups.length) return <p className="hint">No events are recorded on this thread.</p>;
  const forkHref = (event: EventView) => {
    const thread = event.kind === "fork" ? event.detail?.split(" ")[0] : undefined;
    return thread && tree.threads.has(thread) ? routeHref({ view: "run", run, thread }) : undefined;
  };
  return (
    <>
      <div className="events">
        {groups.slice(0, rows).map((g) =>
          g.events.length === 1 ? (
            <EventRow key={g.events[0]!.seq} event={g.events[0]!} href={forkHref(g.events[0]!)} />
          ) : (
            <GroupRows key={g.events[0]!.seq} group={g} forkHref={forkHref} />
          ),
        )}
      </div>
      {groups.length > rows && (
        <button className="more" onClick={() => setRows(rows + ROWS)}>
          Show {Math.min(ROWS, groups.length - rows)} more rows
        </button>
      )}
    </>
  );
}

function GroupRows({ group, forkHref }: { group: EventGroup; forkHref: (e: EventView) => string | undefined }) {
  const [open, setOpen] = useState(false);
  const { kind, channel, events } = group;
  const first = events[0]!;
  const last = events.at(-1)!;
  return (
    <>
      <button className="event group" aria-expanded={open} onClick={() => setOpen(!open)}>
        <span className="seq">
          {first.seq}–{last.seq}
        </span>
        <span className="small mono">{time(last)}</span>
        <span className={`kind ${kind}`}>
          {open ? "▾" : "▸"} {kind} ×{events.length}
        </span>
        <span className="hint mono break">{channel || [first.detail, last.detail].filter(Boolean).join(" … ")}</span>
      </button>
      {open && events.toReversed().map((e) => <EventRow key={e.seq} event={e} href={forkHref(e)} />)}
    </>
  );
}

const EventRow = memo(function EventRow({ event, href }: { event: EventView; href?: string }) {
  return (
    <div className="event">
      <span className="seq">{event.seq}</span>
      <span className="small mono">{time(event)}</span>
      <span className={`kind ${event.kind}`}>{event.kind}</span>
      <span className="mono break">
        {href ? <a href={href}>{event.detail}</a> : event.detail}
        {event.error && <span className="bad"> {event.error}</span>}
        {event.value && <div className="value">{event.value}</div>}
      </span>
    </div>
  );
});

const time = (event: EventView) => new Date(event.at).toLocaleTimeString();
