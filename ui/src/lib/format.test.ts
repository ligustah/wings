import { expect, it } from "vitest";
import { byId, bytes, duration, elapsed } from "./format";

it.each([
  [0.2, "<1ms"],
  [999, "999ms"],
  [1500, "1.50s"],
  [59_400, "59.4s"],
  [61_000, "1m 1s"],
  [3_600_000, "1h 0m"],
])("renders %d ms as %s", (ms, text) => expect(duration(ms)).toBe(text));

it("keeps a running time in whole seconds", () => {
  expect(elapsed(1999)).toBe("1s");
  expect(elapsed(-5)).toBe("0s");
});

it("scales bytes", () => {
  expect(bytes(512)).toBe("512 B");
  expect(bytes(1536)).toBe("1.5 KB");
  expect(bytes(300 * 1024 ** 2)).toBe("300 MB");
});

it("orders ids by number", () => {
  expect(["main.10", "main.2", "main"].sort(byId)).toEqual(["main", "main.2", "main.10"]);
});
