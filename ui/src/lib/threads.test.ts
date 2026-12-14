import { describe, expect, it } from "vitest";
import type { Job, ThreadInfo } from "../live/types";
import { buildTree, descend, groupSiblings, isWithin, parentOf } from "./threads";

const at = (s: number) => new Date(s * 1000).toISOString();

const thread = (id: string, more: Partial<ThreadInfo> = {}): ThreadInfo => ({
  id,
  status: "running",
  attempts: 1,
  start: at(0),
  last: at(9),
  end: 1,
  ...more,
});

const job = (id: string, fn = "Work") => ({ thread: id, fn, state: "running", attempt: 1, since: at(1) }) as unknown as Job;

const recorded = (...threads: ThreadInfo[]) => Object.fromEntries(threads.map((t) => [t.id, t]));

describe("buildTree", () => {
  it("orders threads by number and hangs each under its parent", () => {
    const tree = buildTree(recorded(thread("main.10"), thread("main.2"), thread("main"), thread("main.2.0")), {}, false);
    expect(tree.roots).toEqual(["main"]);
    expect(descend(tree, "main")).toEqual(["main", "main.2", "main.2.0", "main.10"]);
  });

  it("shows a job whose history is not here yet", () => {
    const tree = buildTree(recorded(thread("main")), { "1": job("main.0") }, false);
    expect(tree.threads.get("main.0")).toMatchObject({ fn: "Work", attempts: 2, start: at(1), unrecorded: true });
    expect(tree.children.get("main")).toEqual(["main.0"]);
  });

  it("makes a thread a root while its parent is unknown", () => {
    expect(buildTree(recorded(thread("main"), thread("main.4.1")), {}, false).roots).toEqual(["main", "main.4.1"]);
  });

  it("ends every thread of a stopped run where it was last heard of", () => {
    const threads = recorded(thread("main"), thread("main.0", { status: "completed" }));
    expect(buildTree(threads, {}, false).threads.get("main")!.ended).toBeUndefined();
    expect(buildTree(threads, {}, false).threads.get("main.0")!.ended).toBe(at(9));
    expect(buildTree(threads, {}, true).threads.get("main")!.ended).toBe(at(9));
  });
});

describe("groupSiblings", () => {
  const siblings = (...fns: string[]) =>
    buildTree(recorded(thread("main"), ...fns.map((fn, i) => thread(`main.${i}`, { fn }))), {}, false);

  it("shows a narrow fan-out thread by thread", () => {
    const tree = siblings("A", "A", "A", "A");
    expect(groupSiblings(tree, tree.children.get("main")!).map((s) => s.kind)).toEqual(Array(4).fill("thread"));
  });

  it("folds a wide one by function, but not the odd ones out", () => {
    const tree = siblings(...Array(9).fill("A"), "B", "B");
    const [cluster, ...rest] = groupSiblings(tree, tree.children.get("main")!);
    expect(cluster).toMatchObject({ kind: "cluster", fn: "A" });
    expect(rest).toEqual([
      { kind: "thread", id: "main.9" },
      { kind: "thread", id: "main.10" },
    ]);
  });
});

it("tells descendants from threads that merely share a prefix", () => {
  expect(isWithin("main.1.2", "main.1")).toBe(true);
  expect(isWithin("main.12", "main.1")).toBe(false);
  expect(parentOf("main.1.2")).toBe("main.1");
  expect(parentOf("main")).toBe("");
});
