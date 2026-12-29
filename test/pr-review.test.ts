import { randomUUID } from "node:crypto";

import type { Redis as UpstashRedis } from "@upstash/redis";
import type { CreateWorkflowRunParams } from "openworkflow/backend";
import { afterAll, describe, expect, test, vi } from "vitest";

import { BackendCore } from "../src/backend.js";
import { ClaimBatcher } from "../src/claim.js";
import type { ClaimManyResult } from "../src/claim.js";
import type { RedisExecutor } from "../src/executor.js";
import { IoredisExecutor } from "../src/ioredis/executor.js";
import { keys } from "../src/keys.js";
import {
  byteLength,
  encodeError,
  PayloadTooLargeError,
  splitIntoParts,
  wireLength,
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

/**
 * A stand-in for the REST client with a script cache. A call tagged
 * "lose" runs the script and then fails, like a lost response.
 */
function fakeUpstash(options: { noscript?: boolean } = {}) {
  const state = { cached: false, executions: 0, loads: 0 };
  const client = {
    evalsha: async (_sha: string, _keys: unknown, args: Array<string>) => {
      const wasCached = state.cached;
      await sleep(5);
      if (!wasCached) {
        throw new Error(
          options.noscript
            ? "NOSCRIPT No matching script"
            : "upstream returned an empty body",
        );
      }
      state.executions++;
      if (args[1] === "lose") throw new Error("socket hang up");
      return '{"ok":true}';
    },
    eval: () => Promise.reject(new Error("the source is never sent")),
    exec: async (command: Array<string>) => {
      if (command[1] === "LOAD") {
        state.loads++;
        // on the server at once; the response takes a while
        state.cached = true;
        await sleep(30);
        return "sha";
      }
      await sleep(5);
      return [state.cached ? 1 : 0];
    },
  };
  // safety: the executor uses only these three methods.
  const executor = new UpstashExecutor(client as unknown as UpstashRedis);
  const call = (tag = "{}"): Promise<unknown> =>
    executor.run("owNow", ["{ow:x}"], ["{}", tag]);
  return { state, call };
}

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

  test("one claim fails a bounded number of expired runs and leaves the rest for later", async () => {
    const backend = createBackend({ redis });
    const past = new Date(Date.now() - 1000);
    const expired = 2300;
    for (let start = 0; start < expired; start += 50) {
      await Promise.all(
        Array.from({ length: Math.min(50, expired - start) }, () =>
          backend.createWorkflowRun({ ...newRun, deadlineAt: past }),
        ),
      );
    }
    const valid = await backend.createWorkflowRun(newRun);
    const claim = (): Promise<unknown> =>
      backend
        .claimWorkflowRun({ workerId: randomUUID(), leaseDurationMs: 30_000 })
        .then((run) => run?.id ?? null);

    // 1000 by the sweep and 1000 more while looking for work, then it stops
    expect(await claim()).toBeNull();
    expect((await backend.countWorkflowRuns()).failed).toBe(2000);
    // the next poll finishes the cleanup and reaches the valid run
    expect(await claim()).toBe(valid.id);
    expect((await backend.countWorkflowRuns()).failed).toBe(expired);
    await backend.stop();
  });

  test("a null config is stored and read back as null", async () => {
    const backend = createBackend({ redis });
    const created = await backend.createWorkflowRun({
      ...newRun,
      config: null,
    });
    expect(created.config).toBeNull();
    const workerId = randomUUID();
    const run = await backend.claimWorkflowRun({
      workerId,
      leaseDurationMs: 30_000,
    });
    expect(run?.config).toBeNull();
    const attempt = await backend.createStepAttempt({
      workflowRunId: created.id,
      workerId,
      stepName: "s",
      kind: "function",
      config: null,
      context: null,
    });
    expect(attempt.config).toBeNull();
    expect((await history(backend, created.id))[0]?.config).toBeNull();
    await backend.stop();
  });

  test("resuming a schedule uses the definition as it is when the resume lands", async () => {
    const namespaceId = randomUUID();
    const other = createBackend({ redis, namespaceId });
    const schedule = {
      id: "s",
      workflowName: "wf",
      input: null,
      timezone: "UTC",
    };
    await other.upsertWorkflowSchedule({ ...schedule, cron: "* * * * *" });
    await other.pauseWorkflowSchedule({
      workflowScheduleId: "s",
      paused: true,
    });

    // between this backend reading the schedule and resuming it, someone
    // changes it from every minute to once a year
    const inner = new IoredisExecutor(redis);
    let interfered = false;
    const racing: RedisExecutor = {
      run: async (name, keyNames, args) => {
        if (name === "owSetScheduleNext" && !interfered) {
          interfered = true;
          await other.upsertWorkflowSchedule({
            ...schedule,
            cron: "0 0 1 1 *",
          });
        }
        return await inner.run(name, keyNames, args);
      },
      batch: (commands) => inner.batch(commands),
      close: () => inner.close(),
    };
    const backend = new BackendCore(racing, { namespaceId });
    const resumed = await backend.pauseWorkflowSchedule({
      workflowScheduleId: "s",
      paused: false,
    });
    expect(interfered).toBe(true);
    expect(resumed.cron).toBe("0 0 1 1 *");
    // not "next minute", which the old definition would give
    expect(resumed.nextRunAt?.getTime()).toBeGreaterThan(
      Date.now() + 60 * 60 * 1000,
    );
    await backend.stop();
    await other.stop();
  });

  test("an invalid date is rejected before anything is written", async () => {
    const backend = createBackend({ redis });
    await expect(
      backend.createWorkflowRun({
        ...newRun,
        availableAt: new Date(Number.NaN),
      }),
    ).rejects.toBeInstanceOf(RangeError);
    await expect(
      backend.createWorkflowRun({ ...newRun, deadlineAt: new Date("nope") }),
    ).rejects.toBeInstanceOf(RangeError);
    expect((await backend.listWorkflowRuns({})).data).toEqual([]);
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

  test("concurrent first calls load a script once and each run once", async () => {
    const { state, call } = fakeUpstash();
    expect(await Promise.all([call(), call(), call()])).toEqual([
      { ok: true },
      { ok: true },
      { ok: true },
    ]);
    expect(state.loads).toBe(1);
    expect(state.executions).toBe(3);
  });

  test.each([true, false])(
    "a script flushed from the server is loaded again (NOSCRIPT reported: %s)",
    async (noscript) => {
      const { state, call } = fakeUpstash({ noscript });
      await call();
      state.cached = false;
      expect(await call()).toEqual({ ok: true });
      expect(state.loads).toBe(2);
      expect(state.executions).toBe(2);
    },
  );

  test("a call that ran but lost its response is not run again, even while another call loads the script", async () => {
    // for a claim, running it again would lease a second batch of runs
    const { state, call } = fakeUpstash();
    const first = call(); // loads the script; its response is still pending
    await sleep(10);
    await expect(call("lose")).rejects.toThrow("socket hang up");
    await first;
    expect(state.executions).toBe(2); // one each
  });

  test("a schedule id that looks like another schedule's chunk key does not collide", async () => {
    const backend = createBackend({
      redis,
      maxPayloadBytes: 128,
      oversizedPayload: "chunk",
    });
    const big = { text: "x".repeat(600) };
    const schedule = { workflowName: "wf", cron: "* * * * *", timezone: "UTC" };
    await backend.upsertWorkflowSchedule({
      ...schedule,
      id: "daily:chunk:input",
      input: { small: true },
    });
    await backend.upsertWorkflowSchedule({
      ...schedule,
      id: "daily",
      input: big,
    });
    expect(
      (
        await backend.getWorkflowSchedule({
          workflowScheduleId: "daily:chunk:input",
        })
      )?.input,
    ).toEqual({ small: true });
    expect(
      (await backend.getWorkflowSchedule({ workflowScheduleId: "daily" }))
        ?.input,
    ).toEqual(big);
    await backend.stop();
  });

  test("chunk mode counts the escaping a REST request adds to inline fields", async () => {
    const inner = new IoredisExecutor(redis);
    let largest = 0;
    const measuring: RedisExecutor = {
      run: async (name, keyNames, args) => {
        // a REST request carries the script argument as a JSON string
        largest = Math.max(largest, byteLength(JSON.stringify(args[0])));
        return await inner.run(name, keyNames, args);
      },
      batch: (commands) => inner.batch(commands),
      close: () => inner.close(),
    };
    const backend = new BackendCore(measuring, {
      namespaceId: randomUUID(),
      maxPayloadBytes: 1024,
      oversizedPayload: "chunk",
    });
    // 402 bytes as JSON text and 802 inside the script argument, but about
    // 1600 in a REST request body
    const input = '"'.repeat(200);
    const run = await backend.createWorkflowRun({ ...newRun, input });
    expect(largest).toBeLessThanOrEqual(1024 + 512);
    expect(
      (await backend.getWorkflowRun({ workflowRunId: run.id }))?.input,
    ).toBe(input);
    await backend.stop();
  });

  test("a truncated error fits the limit as a REST request carries it", () => {
    const encoded = encodeError({ message: "\\".repeat(3000) }, 1024);
    expect(wireLength(encoded)).toBeLessThanOrEqual(1024);
    expect(JSON.parse(encoded)).toMatchObject({
      message: expect.stringContaining("[truncated]") as unknown,
    });
    // the smallest allowed limit still holds the fallback
    expect(
      wireLength(encodeError({ name: "E", message: "m".repeat(500) }, 64)),
    ).toBeLessThanOrEqual(64);
  });
});
