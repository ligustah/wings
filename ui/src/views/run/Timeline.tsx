import { memo, useCallback, useMemo, useState } from "react";
import type { EventView } from "../../history/api";
import type { EventLog } from "../../history/store";
import { duration, elapsed } from "../../lib/format";
import { isTerminal, type Thread } from "../../lib/threads";
import { useNow } from "../../lib/time";
import { countKinds, marksOf, spansOf } from "../../lib/timeline";
import { routeHref } from "../../route";

/** The stretch of time drawn, in Unix milliseconds. */
interface Range {
  start: number;
  end: number;
}

interface Picked {
  thread: string;
  event: EventView;
}

// The end of a live timeline moves on in steps this long, not at every tick.
const STEP_MS = 5000;

// Events within this share of the range are drawn as one mark.
const MARK_WIDTH = 0.006;

const TICKS = [0, 0.2, 0.4, 0.6, 0.8, 1];

interface TimelineProps {
  lanes: Thread[];
  logs: ReadonlyMap<string, EventLog>;
  /** When the range starts; without it, when the first thread did. */
  since?: string;
  run: string;
  selected: string;
}

/** Timeline draws threads side by side against time, with what each recorded. */
export function Timeline({ lanes, logs, since, run, selected }: TimelineProps) {
  const [picked, setPicked] = useState<Picked>();
  const pick = useCallback((thread: string, event: EventView) => setPicked({ thread, event }), []);
  const range = useRange(lanes, since);
  return (
    <>
      <div className="timeline">
        <div className="ruler">
          {TICKS.map((at) => (
            <span key={at} style={{ left: `${100 * at}%` }}>
              {at === 1 ? clock(range.end) : clock(range.start + at * (range.end - range.start))}
            </span>
          ))}
        </div>
        {lanes.map((thread) => (
          <Lane
            key={thread.id}
            thread={thread}
            events={logs.get(thread.id)?.events}
            range={range}
            run={run}
            selected={thread.id === selected}
            onPick={pick}
          />
        ))}
      </div>
      {picked && <Inspector picked={picked} onClose={() => setPicked(undefined)} />}
    </>
  );
}

const clock = (ms: number) => new Date(ms).toLocaleTimeString();

function useRange(lanes: Thread[], since?: string): Range {
  const now = useNow();
  const live = lanes.some((t) => !t.ended);
  const start = since ? Date.parse(since) : Math.min(...lanes.map((t) => (t.start ? Date.parse(t.start) : now)));
  const end = live
    ? Math.ceil(now / STEP_MS) * STEP_MS
    : Math.max(start + 1, ...lanes.map((t) => (t.ended ? Date.parse(t.ended) : 0)));
  return useMemo(() => ({ start, end }), [start, end]);
}

interface LaneProps {
  thread: Thread;
  events?: EventView[];
  range: Range;
  run: string;
  selected: boolean;
  onPick: (thread: string, event: EventView) => void;
}

const Lane = memo(function Lane({ thread, events = NO_EVENTS, range, run, selected, onPick }: LaneProps) {
  const span = range.end - range.start;
  const spans = useMemo(() => spansOf(events), [events]);
  const marks = useMemo(() => marksOf(events, span * MARK_WIDTH), [events, span]);
  // Where a stretch of time lies on the lane, cut to the range drawn.
  const place = (from = range.start, to = range.end) => {
    const left = Math.max(0, (from - range.start) / span);
    const right = Math.min(1, (to - range.start) / span);
    return { left: `${100 * left}%`, width: `${100 * Math.max(0, right - left)}%` };
  };
  const started = thread.start ? Date.parse(thread.start) : undefined;
  const ended = thread.ended ? Date.parse(thread.ended) : undefined;
  const state = isTerminal(thread.status) ? thread.status : (thread.job?.state ?? thread.status);
  const lived = started && elapsed((ended ?? range.end) - started);

  return (
    <div className="lane">
      <a
        className={`lane-label ${state} ${selected ? "selected" : ""}`}
        href={routeHref({ view: "run", run, thread: thread.id })}
        title={[thread.id, thread.fn, state, thread.job?.worker].filter(Boolean).join(" · ")}
      >
        {thread.id} <span className="small">{lived}</span>
      </a>
      <div className="track">
        {started && <div className={`life ${state}`} style={place(started, ended)} />}
        {spans.map((s) => (
          <button
            key={s.event.seq}
            className={`span ${s.end ? "" : "running"} ${s.event.error ? "error" : ""}`}
            style={place(s.start, s.end)}
            title={`${s.name} · ${s.end ? (s.start ? duration(s.end - s.start) : "returned") : "running"}`}
            onClick={() => onPick(thread.id, s.event)}
          />
        ))}
        {marks.map((m) => {
          const last = m.events.at(-1)!;
          const many = m.events.length > 1;
          return (
            <button
              key={last.seq}
              className={`mark ${m.kind} ${many ? "many" : ""} ${last.error ? "error" : ""}`}
              style={many ? place(m.start, m.end) : { left: place(m.start).left }}
              title={many ? `${countKinds(m.events)} over ${duration(m.end - m.start)}` : (last.detail ?? m.kind)}
              onClick={() => onPick(thread.id, last)}
            />
          );
        })}
      </div>
    </div>
  );
});

const NO_EVENTS: EventView[] = [];

function Inspector({ picked: { thread, event }, onClose }: { picked: Picked; onClose: () => void }) {
  return (
    <div className="inspector">
      <button className="close" aria-label="close" onClick={onClose}>
        ×
      </button>
      <div>
        <b className={`kind ${event.kind}`}>{event.kind}</b>{" "}
        <span className="small mono">
          {thread} · #{event.seq} · {new Date(event.at).toLocaleString()}
        </span>
      </div>
      {event.detail && <div className="mono break">{event.detail}</div>}
      {event.error && <div className="mono bad break">{event.error}</div>}
      {event.value && <pre>{event.value}</pre>}
    </div>
  );
}
