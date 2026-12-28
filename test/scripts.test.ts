import { randomUUID } from "node:crypto";

import { afterAll, describe, expect, test } from "vitest";

import { IoredisExecutor } from "../src/ioredis/executor.js";
import { createRedis } from "./support.js";

describe("IoredisExecutor", () => {
  const redis = createRedis();
  const executor = new IoredisExecutor(redis);
  const p = `{ow:${randomUUID()}}`;

  afterAll(async () => {
    await redis.quit();
  });

  test("runs a script and returns its parsed reply", async () => {
    const now = await executor.run("owNow", [p], []);
    expect(typeof now).toBe("number");
    expect(Math.abs(Number(now) - Date.now())).toBeLessThan(5000);
  });

  test("still runs after the script cache is flushed", async () => {
    await executor.run("owNow", [p], []);
    await redis.script("FLUSH");
    expect(typeof (await executor.run("owNow", [p], []))).toBe("number");
  });

  test("runs plain commands in one batch", async () => {
    const key = `${p}:batch`;
    const replies = await executor.batch([
      ["SET", key, "1"],
      ["GET", key],
      ["DEL", key],
    ]);
    expect(replies).toEqual(["OK", "1", 1]);
  });
});
