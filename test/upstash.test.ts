import { randomUUID } from "node:crypto";

import { testBackend } from "openworkflow/testing";
import { afterAll, describe, expect, test } from "vitest";

import { UpstashExecutor } from "../src/upstash/executor.js";
import {
  createRedis,
  createUpstashBackend,
  createUpstashRedis,
} from "./support.js";

describe("UpstashExecutor", () => {
  const tcp = createRedis();
  const executor = new UpstashExecutor(createUpstashRedis());
  const p = `{ow:${randomUUID()}}`;

  afterAll(async () => {
    await tcp.quit();
  });

  test("runs a script and returns its parsed reply", async () => {
    const now = await executor.run("owNow", [p], []);
    expect(typeof now).toBe("number");
    expect(Math.abs(Number(now) - Date.now())).toBeLessThan(5000);
  });

  test("still runs after the script cache is flushed", async () => {
    await executor.run("owNow", [p], []);
    await tcp.script("FLUSH");
    expect(typeof (await executor.run("owNow", [p], []))).toBe("number");
  });

  test("runs plain commands in order and returns raw replies", async () => {
    const key = `${p}:batch`;
    // values that look like JSON must come back as the strings they are
    const replies = await executor.batch([
      ["RPUSH", key, "~123"],
      ["RPUSH", key, '~{"a":1}'],
      ["LINDEX", key, 0],
      ["LINDEX", key, 1],
      ["DEL", key],
    ]);
    expect(replies).toEqual([1, 2, "~123", '~{"a":1}', 1]);
  });

  test("cannot wait for wake-ups", () => {
    expect("listenForWake" in executor).toBe(false);
  });
});

describe("official suite over Upstash REST", () => {
  testBackend({
    setup: async () => createUpstashBackend(),
    teardown: async (backend) => {
      await backend.stop();
    },
  });
});
