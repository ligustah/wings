import { describe, expect, it } from "vitest";
import { merge } from "./merge";

describe("merge", () => {
  it("adds, changes and removes", () => {
    const state = { a: 1, gone: 2, deep: { x: 1, y: 2 } };
    expect(merge(state, { a: 3, gone: null, deep: { y: null, z: 4 } })).toEqual({ a: 3, deep: { x: 1, z: 4 } });
  });

  it("replaces an array whole", () => {
    expect(merge({ xs: [1, 2, 3] }, { xs: [4] })).toEqual({ xs: [4] });
  });

  it("drops the nulls of an object that is new", () => {
    expect(merge({}, { job: { id: "1", worker: null } })).toEqual({ job: { id: "1" } });
  });

  it("leaves the old state alone and keeps what did not change", () => {
    const state = { jobs: { a: { n: 1 }, b: { n: 1 } }, status: { workers: 4 } };
    const next = merge(state, { jobs: { a: { n: 2 } } });
    expect(state.jobs.a.n).toBe(1);
    expect(next.jobs.a).toEqual({ n: 2 });
    expect(next.jobs.b).toBe(state.jobs.b);
    expect(next.status).toBe(state.status);
  });
});
