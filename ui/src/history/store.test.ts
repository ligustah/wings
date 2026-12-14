import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { EventView } from "./api";
import { HistoryStore } from "./store";

// A history with an event at every even offset, as transactions leave them.
let length = 0;
let asked: string[] = [];

beforeEach(() => {
  asked = [];
  vi.stubGlobal("fetch", async (url: string) => {
    const query = new URL(url, "http://x").searchParams;
    asked.push(query.toString());
    const limit = Number(query.get("limit"));
    const before = query.has("before");
    const from = before ? Math.max(0, Number(query.get("before")) - limit) : Number(query.get("from"));
    const next = before ? Number(query.get("before")) : Math.min(length, from + limit);
    const events: EventView[] = [];
    for (let seq = from; seq < next; seq++) if (seq % 2 === 0) events.push({ seq, at: "", kind: "effect" });
    return Response.json({ events, from, next, done: next >= length });
  });
});

afterEach(() => vi.unstubAllGlobals());

const settled = (store: HistoryStore) =>
  vi.waitFor(() => {
    const log = store.snapshot().get("main")!;
    if (log.loading) throw new Error("still loading");
    return log;
  });

it("reads the newest events, then only what is added", async () => {
  const store = new HistoryStore("run");
  length = 5000;
  store.sync("main", length, true);
  expect(await settled(store)).toMatchObject({ from: 3000, next: 5000 });

  store.sync("main", length, true);
  expect(asked).toHaveLength(1);

  length = 5010;
  store.sync("main", length, true);
  const log = await settled(store);
  expect(log.next).toBe(5010);
  expect(log.events).toHaveLength(1005);
  expect(asked[1]).toBe("from=5000&limit=2000");
});

it("reads back to the beginning without a gap", async () => {
  const store = new HistoryStore("run");
  length = 9000;
  store.sync("main", length, true);
  while ((await settled(store)).from > 0) store.earlier("main");
  const seqs = (await settled(store)).events.map((e) => e.seq);
  expect(seqs).toEqual(Array.from({ length: 4500 }, (_, i) => 2 * i));
});

it("begins again when the history did", async () => {
  const store = new HistoryStore("run");
  length = 100;
  store.sync("main", length, true);
  await settled(store);
  length = 4;
  store.sync("main", length, true);
  expect((await settled(store)).events.map((e) => e.seq)).toEqual([0, 2]);
});

it("stops at an error until it is told to retry", async () => {
  const answers = fetch;
  vi.stubGlobal("fetch", async () => new Response("no such thread", { status: 404 }));
  const store = new HistoryStore("run");
  length = 10;
  store.sync("main", length, true);
  expect((await settled(store)).error).toBe("no such thread");

  vi.stubGlobal("fetch", answers);
  store.sync("main", length, true);
  expect(asked).toHaveLength(0);
  store.retry("main");
  store.sync("main", length, true);
  expect((await settled(store)).events).toHaveLength(5);
});
