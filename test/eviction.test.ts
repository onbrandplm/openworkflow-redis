import { afterAll, afterEach, describe, expect, test, vi } from "vitest";

import { createBackend, createRedis } from "./support.js";

const WARNING =
  'openworkflow-redis: maxmemory-policy is "allkeys-lru"; workflow state can be evicted. Set it to "noeviction".';

describe("eviction policy check", () => {
  const redis = createRedis();

  afterEach(async () => {
    vi.restoreAllMocks();
    await redis.config("SET", "maxmemory-policy", "noeviction");
  });

  afterAll(async () => {
    await redis.quit();
  });

  test("reports noeviction as ok", async () => {
    const backend = createBackend({ redis });
    expect(await backend.checkConfiguration()).toEqual({
      maxmemoryPolicy: "noeviction",
      ok: true,
    });
  });

  test("reports an evicting policy and warns once, on first use", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    await redis.config("SET", "maxmemory-policy", "allkeys-lru");
    const backend = createBackend({ redis });
    expect(warn).not.toHaveBeenCalled();

    await backend.countWorkflowRuns();
    await backend.countWorkflowRuns();
    await vi.waitFor(() => {
      expect(warn).toHaveBeenCalledWith(WARNING);
    });
    expect(warn).toHaveBeenCalledTimes(1);

    expect(await backend.checkConfiguration()).toEqual({
      maxmemoryPolicy: "allkeys-lru",
      ok: false,
    });
  });

  test("does not warn when the policy is noeviction", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const backend = createBackend({ redis });
    await backend.countWorkflowRuns();
    await backend.checkConfiguration();
    expect(warn).not.toHaveBeenCalled();
  });

  test("treats a server that refuses CONFIG as ok and stays quiet", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const managed = createRedis();
    managed.config = (() =>
      Promise.reject(
        new Error("ERR unknown command 'config'"),
      )) as typeof managed.config;
    try {
      const backend = createBackend({ redis: managed });
      expect(await backend.checkConfiguration()).toEqual({
        maxmemoryPolicy: null,
        ok: true,
      });
      await backend.countWorkflowRuns();
      expect(warn).not.toHaveBeenCalled();
    } finally {
      await managed.quit();
    }
  });
});
