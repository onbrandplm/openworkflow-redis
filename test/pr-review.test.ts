import { randomUUID } from "node:crypto";

import type { Redis as UpstashRedis } from "@upstash/redis";
import type { CreateWorkflowRunParams } from "openworkflow/backend";
import { afterAll, describe, expect, test, vi } from "vitest";

import { ClaimBatcher } from "../src/claim.js";
import type { ClaimManyResult } from "../src/claim.js";
import { IoredisExecutor } from "../src/ioredis/executor.js";
import { keys } from "../src/keys.js";
import {
  byteLength,
  encodeError,
  PayloadTooLargeError,
  splitIntoParts,
} from "../src/payload.js";
import { UpstashExecutor } from "../src/upstash/executor.js";
import { createBackend, createRedis, history } from "./support.js";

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

const empty: ClaimManyResult = { runs: [], nextAvailableAt: null, now: 0 };

describe("pull request review", () => {
  const redis = createRedis();

  afterAll(async () => {
    await redis.quit();
  });

  test("completing a step again returns the stored output, not an oversized new one", async () => {
    const backend = createBackend({
      redis,
      maxPayloadBytes: 100,
      oversizedPayload: "replay",
    });
    await backend.createWorkflowRun(newRun);
    const workerId = randomUUID();
    const run = await backend.claimWorkflowRun({
      workerId,
      leaseDurationMs: 30_000,
    });
    const attempt = await backend.createStepAttempt({
      workflowRunId: run?.id ?? "",
      workerId,
      stepName: "s",
      kind: "function",
      config: {},
      context: null,
    });
    const ids = { workflowRunId: attempt.workflowRunId, workerId };
    await backend.completeStepAttempt({
      ...ids,
      stepAttemptId: attempt.id,
      output: "small",
    });
    const again = await backend.completeStepAttempt({
      ...ids,
      stepAttemptId: attempt.id,
      output: "x".repeat(500),
    });
    expect(again.output).toBe("small");
    await backend.stop();
  });

  test("replay does not apply to a signal wait: its oversized output is rejected", async () => {
    const backend = createBackend({
      redis,
      maxPayloadBytes: 200,
      oversizedPayload: "replay",
    });
    await backend.createWorkflowRun(newRun);
    const workerId = randomUUID();
    const run = await backend.claimWorkflowRun({
      workerId,
      leaseDurationMs: 30_000,
    });
    const attempt = await backend.createStepAttempt({
      workflowRunId: run?.id ?? "",
      workerId,
      stepName: "wait",
      kind: "signal-wait",
      config: {},
      context: {
        kind: "signal-wait",
        signal: `s-${randomUUID()}`,
        timeoutAt: new Date(Date.now() + 60_000).toISOString(),
      },
    });
    await expect(
      backend.completeStepAttempt({
        workflowRunId: attempt.workflowRunId,
        workerId,
        stepAttemptId: attempt.id,
        output: { data: "x".repeat(500) },
      }),
    ).rejects.toBeInstanceOf(PayloadTooLargeError);
    // still part of the history the worker resumes from
    expect(
      (await history(backend, attempt.workflowRunId)).map((step) => step.id),
    ).toEqual([attempt.id]);
    await backend.stop();
  });

  test("two claims with the same worker id get different runs", async () => {
    const backend = createBackend({ redis });
    await backend.createWorkflowRun(newRun);
    await backend.createWorkflowRun(newRun);
    const workerId = randomUUID();
    const claimed = await Promise.all([
      backend.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 }),
      backend.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 }),
    ]);
    expect(new Set(claimed.map((run) => run?.id)).size).toBe(2);
    expect(claimed.every((run) => run !== null)).toBe(true);
    await backend.stop();
  });

  test("a key prefix with a colon is rejected, so namespaces cannot collide", () => {
    expect(() => keys("a:b", "c")).toThrow(RangeError);
    expect(keys("a", "b:c").p).toBe("{a:b:c}");
  });

  test("a run past its deadline is never claimed, however many expired at once", async () => {
    const backend = createBackend({ redis });
    const past = new Date(Date.now() - 1000);
    // the sweep at the start of a claim handles 1000 runs
    const total = 1003;
    for (let start = 0; start < total; start += 50) {
      await Promise.all(
        Array.from({ length: Math.min(50, total - start) }, () =>
          backend.createWorkflowRun({ ...newRun, deadlineAt: past }),
        ),
      );
    }
    const claimed = await backend.claimWorkflowRun({
      workerId: randomUUID(),
      leaseDurationMs: 30_000,
    });
    expect(claimed).toBeNull();
    await backend.stop();
  });

  test("the rerun step listing can leave payloads out", async () => {
    const namespaceId = randomUUID();
    const backend = createBackend({ redis, namespaceId });
    await backend.createWorkflowRun(newRun);
    const workerId = randomUUID();
    const run = await backend.claimWorkflowRun({
      workerId,
      leaseDurationMs: 30_000,
    });
    const attempt = await backend.createStepAttempt({
      workflowRunId: run?.id ?? "",
      workerId,
      stepName: "s",
      kind: "function",
      config: {},
      context: null,
    });
    await backend.completeStepAttempt({
      workflowRunId: attempt.workflowRunId,
      workerId,
      stepAttemptId: attempt.id,
      output: "payload-marker-value",
    });
    const reply = await new IoredisExecutor(redis).run(
      "owListSteps",
      [keys("ow", namespaceId).p],
      [
        JSON.stringify({
          runId: attempt.workflowRunId,
          desc: false,
          limit: 10,
          slim: true,
        }),
        "{}",
      ],
    );
    expect(JSON.stringify(reply)).toContain(attempt.id);
    expect(JSON.stringify(reply)).not.toContain("payload-marker-value");
    await backend.stop();
  });

  test("a claim made while stopping does not lease a run", async () => {
    let finishListening: ((wait: null) => void) | undefined;
    const claimMany = vi.fn<() => Promise<ClaimManyResult>>(() =>
      Promise.resolve(empty),
    );
    const batcher = new ClaimBatcher(claimMany, {
      waitMs: 5000,
      listen: () =>
        new Promise((resolve) => {
          finishListening = resolve;
        }),
    });
    const claim = batcher.claim({ workerId: "w", leaseDurationMs: 1000 });
    await sleep(20);
    batcher.stop();
    finishListening?.(null);
    expect(await claim).toBeNull();
    expect(claimMany).not.toHaveBeenCalled();
  });

  test("a claim waits only briefly for the subscription before checking the queue", async () => {
    const readyTimeouts: Array<number> = [];
    const batcher = new ClaimBatcher(() => Promise.resolve(empty), {
      waitMs: 5000,
      listen: (readyTimeoutMs) => {
        readyTimeouts.push(readyTimeoutMs);
        return Promise.resolve(null);
      },
    });
    await batcher.claim({ workerId: "w", leaseDurationMs: 1000 });
    expect(readyTimeouts[0]).toBeLessThanOrEqual(500);
  });

  test("time spent subscribing and claiming counts against the wait", async () => {
    const waits: Array<number> = [];
    const batcher = new ClaimBatcher(() => Promise.resolve(empty), {
      waitMs: 400,
      listen: async (readyTimeoutMs) => {
        await sleep(Math.min(300, readyTimeoutMs));
        return (timeoutMs) => {
          waits.push(timeoutMs);
          return sleep(timeoutMs);
        };
      },
    });
    const started = performance.now();
    await batcher.claim({ workerId: "w", leaseDurationMs: 60_000 });
    expect(waits[0]).toBeLessThanOrEqual(150);
    expect(performance.now() - started).toBeLessThan(650);
  });

  test("repeated wake-up listens on a ready subscription start no timers", async () => {
    const executor = new IoredisExecutor(redis);
    const channel = `{ow:${randomUUID()}}:wake`;
    try {
      expect(await executor.listenForWake(channel, 2000)).not.toBeNull();
      const timers = vi.spyOn(globalThis, "setTimeout");
      for (let index = 0; index < 50; index++) {
        await executor.listenForWake(channel, 2000);
      }
      expect(timers).not.toHaveBeenCalled();
      timers.mockRestore();
    } finally {
      await executor.close();
    }
  });

  test("an error with an oversized name still fits the limit", () => {
    const encoded = encodeError(
      { name: "N".repeat(5000), message: "m".repeat(5000) },
      256,
    );
    expect(byteLength(encoded)).toBeLessThanOrEqual(256);
    expect(JSON.parse(encoded)).toMatchObject({
      message: expect.stringContaining("[truncated]") as unknown,
    });
  });

  test("a limit too small to record an error is rejected at construction", () => {
    expect(() => createBackend({ redis, maxPayloadBytes: 16 })).toThrow(
      RangeError,
    );
    expect(() => createBackend({ redis, maxPayloadBytes: Number.NaN })).toThrow(
      RangeError,
    );
  });

  test("chunk parts stay within the limit once JSON-escaped for REST", () => {
    const text = JSON.stringify({ quotes: '"\\'.repeat(400), text: "héllo" });
    const parts = splitIntoParts(text, 128);
    for (const part of parts) {
      expect(byteLength(JSON.stringify(part))).toBeLessThanOrEqual(128);
    }
    expect(parts.map((part) => part.slice(1)).join("")).toBe(text);
  });

  test("a script loaded by a concurrent call is run, not reported as an error", async () => {
    // both calls miss the cache; by the time this one asks, the other has
    // loaded the script
    let evalshaCalls = 0;
    const fake = {
      evalsha: () => {
        evalshaCalls++;
        return evalshaCalls === 1
          ? Promise.reject(new Error("upstream returned an empty body"))
          : Promise.resolve('{"ok":true}');
      },
      eval: () => Promise.reject(new Error("should not send the source")),
      exec: () => Promise.resolve([1]),
    };
    // safety: the executor uses only these three methods.
    const executor = new UpstashExecutor(fake as unknown as UpstashRedis);
    expect(await executor.run("owNow", ["{ow:x}"], ["{}", "{}"])).toEqual({
      ok: true,
    });
    expect(evalshaCalls).toBe(2);
  });
});
