import { randomUUID } from "node:crypto";

import { Redis } from "ioredis";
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

    await listening(redis, namespaceId);
    await sleep(200);
    expect(state.settledAfterMs).toBeNull();

    const createdAt = performance.now();
    const created = await producer.createWorkflowRun(newRun);
    const run = await claim;
    expect(run?.id).toBe(created.id);
    // woken by the new run, not by the 5 s wait running out (the bound is
    // loose because a shared Docker host can stall for a second)
    expect(performance.now() - createdAt).toBeLessThan(2500);
    await worker.stop();
  });

  test("the wait ends when a delayed run becomes due", async () => {
    const backend = createBackend({ redis, claimWaitMs: 5000 });
    const dueAt = Date.now() + 400;
    const created = await backend.createWorkflowRun({
      ...newRun,
      availableAt: new Date(dueAt),
    });
    const run = await backend.claimWorkflowRun({
      workerId: randomUUID(),
      leaseDurationMs: 10_000,
    });
    expect(run?.id).toBe(created.id);
    // not before it was due (allowing clock skew), and well inside the 5 s wait
    expect(Date.now()).toBeGreaterThanOrEqual(dueAt - 100);
    expect(Date.now()).toBeLessThan(dueAt + 2500);
    await backend.stop();
  });

  test("stop() ends a wait in progress without closing the caller's client", async () => {
    const namespaceId = randomUUID();
    const backend = createBackend({ redis, namespaceId, claimWaitMs: 5000 });
    const claim = backend.claimWorkflowRun({
      workerId: randomUUID(),
      leaseDurationMs: 10_000,
    });
    await listening(redis, namespaceId);
    await sleep(50);
    const stoppedAt = performance.now();
    await backend.stop();
    expect(await claim).toBeNull();
    expect(performance.now() - stoppedAt).toBeLessThan(2500);
    expect(redis.status).toBe("ready");
    expect(await redis.ping()).toBe("PONG");
  });

  test("stop() while the wake-up connection is still opening resolves the claim", async () => {
    // a subscriber that never finishes connecting: nothing listens on port 1
    const slow = createRedis();
    slow.duplicate = () =>
      new Redis({
        host: "127.0.0.1",
        port: 1,
        retryStrategy: () => 50,
        maxRetriesPerRequest: null,
      });
    try {
      const backend = createBackend({ redis: slow, claimWaitMs: 5000 });
      const claim = backend.claimWorkflowRun({
        workerId: randomUUID(),
        leaseDurationMs: 10_000,
      });
      await sleep(100);
      await backend.stop();
      await expect(claim).resolves.toBeNull();
      expect(await slow.ping()).toBe("PONG");
    } finally {
      await slow.quit();
    }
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
      listenForWake: (channel, readyTimeoutMs) =>
        inner.listenForWake(channel, readyTimeoutMs),
      close: () => inner.close(),
    };
    const namespaceId = randomUUID();
    const backend = new BackendCore(
      counting,
      { namespaceId },
      { claimWaitMs: 5000 },
    );
    const claims = Array.from({ length: 10 }, () =>
      backend.claimWorkflowRun({
        workerId: randomUUID(),
        leaseDurationMs: 10_000,
      }),
    );
    await listening(redis, namespaceId);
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
      await counting.ping(); // the first connection can be slow
      const started = performance.now();
      const run = await backend.claimWorkflowRun({
        workerId: randomUUID(),
        leaseDurationMs: 10_000,
      });
      expect(run).toBeNull();
      expect(performance.now() - started).toBeLessThan(2500);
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

/**
 * Resolve once a backend is subscribed to a namespace's wake-up channel.
 * Connecting can be slow on some hosts, so tests wait for it instead of
 * assuming a delay.
 * @param redis - ioredis client
 * @param namespaceId - Namespace whose channel to watch
 */
async function listening(
  redis: ReturnType<typeof createRedis>,
  namespaceId: string,
): Promise<void> {
  const channel = `{ow:${namespaceId}}:wake`;
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    // safety: PUBSUB NUMSUB replies [channel, count].
    const reply = (await redis.pubsub("NUMSUB", channel)) as [string, number];
    if (Number(reply[1]) > 0) return;
    await sleep(5);
  }
  throw new Error("no backend subscribed to the wake-up channel");
}
