import { describe, expect, it } from "vitest";
import type { EventView } from "../history/api";
import { countKinds, groupEvents, marksOf, spansOf } from "./timeline";

const event = (ms: number, kind: string, more: Partial<EventView> = {}): EventView => ({
  seq: ms,
  at: new Date(ms).toISOString(),
  kind,
  ...more,
});

describe("spansOf", () => {
  it("nests calls", () => {
    const spans = spansOf([
      event(0, "call", { detail: "outer" }),
      event(10, "call", { detail: "inner" }),
      event(20, "return"),
      event(30, "return"),
    ]);
    expect(spans.map(({ name, start, end }) => [name, start, end])).toEqual([
      ["inner", 10, 20],
      ["outer", 0, 30],
    ]);
  });

  it("leaves open what started before the events at hand or still runs", () => {
    const [before, running] = spansOf([event(5, "return"), event(10, "call", { detail: "f" })]);
    expect(before).toMatchObject({ start: undefined, end: 5 });
    expect(running).toMatchObject({ start: 10, name: "f" });
    expect(running!.end).toBeUndefined();
  });
});

describe("marksOf", () => {
  it("joins what is too close to tell apart", () => {
    const marks = marksOf([event(0, "fork"), event(5, "fork"), event(8, "join"), event(100, "join")], 10);
    expect(marks.map((m) => [m.kind, m.events.length])).toEqual([
      ["mixed", 3],
      ["join", 1],
    ]);
  });

  it("bounds a mark's width however dense the events are", () => {
    const marks = marksOf(Array.from({ length: 100 }, (_, i) => event(i, "effect")), 9);
    expect(marks).toHaveLength(10);
  });

  it("keeps an error apart", () => {
    const marks = marksOf([event(0, "join"), event(1, "join", { error: "boom" }), event(2, "join")], 10);
    expect(marks.map((m) => m.events.length)).toEqual([1, 1, 1]);
  });
});

it("groups consecutive events of a kind on one channel", () => {
  const groups = groupEvents([
    event(0, "recv", { detail: "main.ch1 #0" }),
    event(1, "recv", { detail: "main.ch1 #1" }),
    event(2, "recv", { detail: "main.ch2 #0" }),
    event(3, "fork"),
    event(4, "fork", { error: "boom" }),
  ]);
  expect(groups.map((g) => [g.kind, g.channel, g.events.length])).toEqual([
    ["recv", "main.ch1", 2],
    ["recv", "main.ch2", 1],
    ["fork", "", 1],
    ["fork", "", 1],
  ]);
});

it("counts kinds", () => {
  expect(countKinds([event(0, "fork"), event(1, "join"), event(2, "fork")])).toBe("2 fork, 1 join");
  expect(countKinds([])).toBe("");
});
