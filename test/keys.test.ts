import { describe, expect, test } from "vitest";

import { keys } from "../src/keys.js";

describe("keys", () => {
  const k = keys("ow", "ns1");

  test("builds a run key under the namespace hash tag", () => {
    expect(k.run("abc")).toBe("{ow:ns1}:run:abc");
  });

  test("every key starts with the namespace hash tag", () => {
    const all = [
      k.run("a"),
      k.runChunk("a", "input"),
      k.runsAll,
      k.runsStatus("pending"),
      k.runsWorkflow("wf"),
      k.claimPending,
      k.claimRunning,
      k.runsDeadline,
      k.runsDone("completed"),
      k.runChildren("a"),
      k.idem("wf", "key"),
      k.step("s"),
      k.stepChunk("s", "output"),
      k.steps("a"),
      k.sched("x"),
      k.schedsAll,
      k.schedsDue,
      k.stage("u"),
      k.wake,
    ];
    for (const key of all) expect(key.startsWith("{ow:ns1}:")).toBe(true);
    expect(k.p).toBe("{ow:ns1}");
  });

  test("rejects braces, which would break the hash tag", () => {
    expect(() => keys("ow", "a}b")).toThrow(RangeError);
    expect(() => keys("o{w", "ns")).toThrow(RangeError);
  });
});
