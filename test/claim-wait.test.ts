import { randomUUID } from "node:crypto";

import type { CreateWorkflowRunParams } from "openworkflow/backend";
import { afterAll, describe, expect, test } from "vitest";

import { BackendCore } from "../src/backend.js";
import type { RedisExecutor } from "../src/executor.js";
import { IoredisExecutor } from "../src/ioredis/executor.js";
import { createBackend, createRedis } from "./support.js";

const newRun: CreateWorkflowRunParams = {
  workflowName: "wf",
  version: null,
  idempotencyKey: null,
  config: {},
  context: null,
  input: null,
  parentStepAttemptNamespaceId: null,
  parentStepAttemptId: null,
  availableAt: null,
  deadlineAt: null,
};

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Track whether a promise has settled, and when.
 * @param promise - Promise to watch
 * @returns Live state
 */
function watch<T>(promise: Promise<T>): {
  settledAfterMs: number | null;
  value?: T;
} {
  const started = performance.now();
  const state: { settledAfterMs: number | null; value?: T } = {
    settledAfterMs: null,
  };
  void promise.then((value) => {
    state.value = value;
    state.settledAfterMs = performance.now() - started;
    return value;
  });
  return state;
}

describe("claimWaitMs", () => {
  const redis = createRedis();

  afterAll(async () => {
    await redis.quit();
  });

  test("an empty claim waits, and a new run ends the wait at once", async () => {
    const namespaceId = randomUUID();
    const worker = createBackend({ redis, namespaceId, claimWaitMs: 5000 });
    const producer = createBackend({ redis, namespaceId });
    const claim = worker.claimWorkflowRun({
      workerId: randomUUID(),
      leaseDurationMs: 10_000,
    });
    const state = watch(claim);

    await sleep(200);
    expect(state.settledAfterMs).toBeNull();

    const created = await producer.createWorkflowRun(newRun);
    const run = await claim;
    expect(run?.id).toBe(created.id);
    expect(state.settledAfterMs).toBeLessThan(700);
    await worker.stop();
  });

  test("the wait ends when a delayed run becomes due", async () => {
    const backend = createBackend({ redis, claimWaitMs: 5000 });
    const created = await backend.createWorkflowRun({
      ...newRun,
      availableAt: new Date(Date.now() + 300),
    });
    const claim = backend.claimWorkflowRun({
      workerId: randomUUID(),
      leaseDurationMs: 10_000,
    });
    const state = watch(claim);
    const run = await claim;
    expect(run?.id).toBe(created.id);
    expect(state.settledAfterMs).toBeGreaterThanOrEqual(200);
    expect(state.settledAfterMs).toBeLessThan(1500);
    await backend.stop();
  });

  test("stop() ends a wait in progress without closing the caller's client", async () => {
    const backend = createBackend({ redis, claimWaitMs: 5000 });
    const claim = backend.claimWorkflowRun({
      workerId: randomUUID(),
      leaseDurationMs: 10_000,
    });
    const state = watch(claim);
    await sleep(100);
    await backend.stop();
    expect(await claim).toBeNull();
    expect(state.settledAfterMs).toBeLessThan(700);
    expect(redis.status).toBe("ready");
    expect(await redis.ping()).toBe("PONG");
  });

  test("ten idle slots waiting for a second issue at most two commands", async () => {
    const inner = new IoredisExecutor(redis);
    const calls: Array<string> = [];
    const counting: RedisExecutor = {
      run: async (name, keys, args) => {
        calls.push(name);
        return await inner.run(name, keys, args);
      },
      batch: (commands) => inner.batch(commands),
      listenForWake: (channel) => inner.listenForWake(channel),
      close: () => inner.close(),
    };
    const backend = new BackendCore(
      counting,
      { namespaceId: randomUUID() },
      { claimWaitMs: 5000 },
    );
    const claims = Array.from({ length: 10 }, () =>
      backend.claimWorkflowRun({
        workerId: randomUUID(),
        leaseDurationMs: 10_000,
      }),
    );
    await sleep(1000);
    expect(calls).toEqual(["owClaimRuns"]);
    await backend.stop();
    expect(await Promise.all(claims)).toEqual(claims.map(() => null));
    // stopping does not claim again
    expect(calls).toEqual(["owClaimRuns"]);
  });

  test("without claimWaitMs an empty claim returns at once and opens no connection", async () => {
    let duplicated = 0;
    const counting = createRedis();
    const duplicate = counting.duplicate.bind(counting);
    counting.duplicate = (...args: Parameters<typeof duplicate>) => {
      duplicated++;
      return duplicate(...args);
    };
    try {
      const backend = createBackend({ redis: counting });
      const started = performance.now();
      const run = await backend.claimWorkflowRun({
        workerId: randomUUID(),
        leaseDurationMs: 10_000,
      });
      expect(run).toBeNull();
      expect(performance.now() - started).toBeLessThan(200);
      expect(duplicated).toBe(0);
      await backend.stop();
    } finally {
      await counting.quit();
    }
  });

  test.each([-1, Number.NaN, Number.POSITIVE_INFINITY])(
    "rejects claimWaitMs %d",
    (value) => {
      expect(() => createBackend({ redis, claimWaitMs: value })).toThrow(
        RangeError,
      );
    },
  );
});
