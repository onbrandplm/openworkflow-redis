import { randomUUID } from "node:crypto";

import type { Redis } from "ioredis";
import { OpenWorkflow } from "openworkflow";
import type { RetryPolicy } from "openworkflow";
import type {
  CreateWorkflowRunParams,
  WorkflowRun,
} from "openworkflow/backend";
import { afterAll, describe, expect, test } from "vitest";

import type { BackendCore, BackendOptions, KeepRuns } from "../src/backend.js";
import { normalizeKeep } from "../src/retention.js";
import {
  createBackend as createTcpBackend,
  createRedis,
  createUpstashBackend,
  lastingKeys,
} from "./support.js";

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

const noRetry: RetryPolicy = {
  initialInterval: "1s",
  backoffCoefficient: 2,
  maximumInterval: "1s",
  maximumAttempts: 1,
};

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

async function claimNew(
  backend: BackendCore,
): Promise<{ run: WorkflowRun; workerId: string }> {
  const run = await backend.createWorkflowRun(newRun);
  const workerId = randomUUID();
  await backend.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 });
  return { run, workerId };
}

async function completeNew(backend: BackendCore): Promise<WorkflowRun> {
  const { run, workerId } = await claimNew(backend);
  return await backend.completeWorkflowRun({
    workflowRunId: run.id,
    workerId,
    output: null,
  });
}

async function failNew(backend: BackendCore): Promise<WorkflowRun> {
  const { run, workerId } = await claimNew(backend);
  return await backend.failWorkflowRun({
    workflowRunId: run.id,
    workerId,
    error: { message: "boom" },
    retryPolicy: noRetry,
  });
}

describe("normalizeKeep", () => {
  test.each<[KeepRuns | undefined, ReturnType<typeof normalizeKeep>]>([
    [undefined, null],
    [false, null],
    [true, { age: null, count: 0 }],
    [1000, { age: null, count: 1000 }],
    [0, { age: null, count: 0 }],
    [
      { age: 3600, count: 1000 },
      { age: 3600, count: 1000 },
    ],
    [{ age: 86_400 }, { age: 86_400, count: null }],
    [{ count: 5 }, { age: null, count: 5 }],
    [{}, null],
  ])("%j -> %j", (option, expected) => {
    expect(normalizeKeep(option)).toEqual(expected);
  });

  test.each<KeepRuns>([
    -1,
    1.5,
    Number.NaN,
    { age: Number.NaN },
    { age: -1 },
    { count: -2 },
  ])("rejects %j", (option) => {
    expect(() => normalizeKeep(option)).toThrow(RangeError);
  });
});

describe.each<[string, (redis: Redis, options: BackendOptions) => BackendCore]>(
  [
    ["ioredis", (redis, options) => createTcpBackend({ redis, ...options })],
    ["Upstash REST", (_redis, options) => createUpstashBackend(options)],
  ],
)("retention (%s)", (_transport, make) => {
  const redis = createRedis();
  const createBackend = (
    options: BackendOptions & { redis?: Redis } = {},
  ): BackendCore => {
    const { redis: _ignored, ...rest } = options;
    return make(redis, { namespaceId: randomUUID(), ...rest });
  };

  afterAll(async () => {
    await redis.quit();
  });

  test("the constructor rejects an invalid option", () => {
    expect(() => createBackend({ redis, removeOnComplete: -1 })).toThrow(
      RangeError,
    );
  });

  test("keeps finished runs by default", async () => {
    const backend = createBackend({ redis });
    const run = await completeNew(backend);
    expect(
      (await backend.getWorkflowRun({ workflowRunId: run.id }))?.status,
    ).toBe("completed");
  });

  test("removeOnComplete: true removes a run and everything it owns", async () => {
    const namespaceId = randomUUID();
    const backend = createBackend({
      redis,
      namespaceId,
      removeOnComplete: true,
    });
    const { run, workerId } = await claimNew(backend);
    const step = await backend.createStepAttempt({
      workflowRunId: run.id,
      workerId,
      stepName: "wait",
      kind: "signal-wait",
      config: {},
      context: {
        kind: "signal-wait",
        signal: "go",
        timeoutAt: new Date().toISOString(),
      },
    });
    await backend.sendSignal({
      signal: "go",
      data: { a: 1 },
      idempotencyKey: null,
    });
    await backend.completeStepAttempt({
      workflowRunId: run.id,
      stepAttemptId: step.id,
      workerId,
      output: { a: 1 },
    });

    const completed = await backend.completeWorkflowRun({
      workflowRunId: run.id,
      workerId,
      output: { done: true },
    });
    // the caller still gets the finished run back
    expect(completed).toMatchObject({
      status: "completed",
      output: { done: true },
    });

    expect(await backend.getWorkflowRun({ workflowRunId: run.id })).toBeNull();
    expect(await backend.getStepAttempt({ stepAttemptId: step.id })).toBeNull();
    expect(
      await backend.getSignalDelivery({ stepAttemptId: step.id }),
    ).toBeUndefined();
    expect((await backend.countWorkflowRuns()).completed).toBe(0);
    expect((await backend.listWorkflowRuns({})).data).toEqual([]);
    const left = await lastingKeys(redis, namespaceId);
    expect(
      left.filter((key) => key.includes(run.id) || key.includes(step.id)),
    ).toEqual([]);
    expect(left).toEqual([]);
  });

  test("removeOnComplete: true keeps failed runs", async () => {
    const backend = createBackend({ redis, removeOnComplete: true });
    const failed = await failNew(backend);
    expect(
      (await backend.getWorkflowRun({ workflowRunId: failed.id }))?.status,
    ).toBe("failed");
  });

  test("a count keeps only the newest runs", async () => {
    const backend = createBackend({ redis, removeOnComplete: 2 });
    const runs = [];
    for (let index = 0; index < 5; index++) {
      runs.push(await completeNew(backend));
      await sleep(2);
    }
    const kept = await backend.listWorkflowRuns({});
    expect(kept.data.map((run) => run.id)).toEqual([runs[4]?.id, runs[3]?.id]);
    expect((await backend.countWorkflowRuns()).completed).toBe(2);
  });

  test("age and count together: either bound removes", async () => {
    const backend = createBackend({
      redis,
      removeOnComplete: { age: 3600, count: 1 },
    });
    for (let index = 0; index < 3; index++) await completeNew(backend);
    expect((await backend.countWorkflowRuns()).completed).toBe(1);
  });

  test("an age removes failed and canceled runs once they are old enough", async () => {
    const backend = createBackend({ redis, removeOnFail: { age: 1 } });
    const failed = await failNew(backend);
    const pending = await backend.createWorkflowRun({
      ...newRun,
      availableAt: new Date(Date.now() + 60_000),
    });
    const canceled = await backend.cancelWorkflowRun({
      workflowRunId: pending.id,
    });
    expect(canceled.status).toBe("canceled");
    expect(
      await backend.getWorkflowRun({ workflowRunId: failed.id }),
    ).not.toBeNull();

    await sleep(1200);
    // any worker poll enforces the age, even with nothing to claim
    await backend.claimWorkflowRun({
      workerId: randomUUID(),
      leaseDurationMs: 1000,
    });
    expect(
      await backend.getWorkflowRun({ workflowRunId: failed.id }),
    ).toBeNull();
    expect(
      await backend.getWorkflowRun({ workflowRunId: canceled.id }),
    ).toBeNull();
  });

  test("a child run outlives removal until its parent has finished", async () => {
    const namespaceId = randomUUID();
    const backend = createBackend({
      redis,
      namespaceId,
      removeOnComplete: true,
    });
    const client = new OpenWorkflow({ backend });
    let result: number | undefined;
    const child = client.defineWorkflow<{ n: number }, number>(
      { name: "child" },
      async ({ input, step }) =>
        await step.run({ name: "double" }, () => input.n * 2),
    );
    const parent = client.defineWorkflow<null, number>(
      { name: "parent" },
      async ({ step }) => {
        const doubled = await step.runWorkflow(child.workflow.spec, { n: 21 });
        result = doubled + 1;
        return result;
      },
    );

    // handle.result() cannot be used here: the parent is removed the moment
    // it completes, which is the documented cost of removeOnComplete: true
    const handle = await parent.run(null);
    const worker = client.newWorker({ concurrency: 2 });
    const deadline = Date.now() + 25_000;
    try {
      // oxlint-disable-next-line eslint/no-unmodified-loop-condition -- the workflow function sets it
      while (result === undefined && Date.now() < deadline) {
        await worker.tick();
        await sleep(5);
      }
      // let the worker record the parent's completion
      while (
        Date.now() < deadline &&
        (await backend.getWorkflowRun({ workflowRunId: handle.workflowRun.id }))
      ) {
        await worker.tick();
        await sleep(5);
      }
    } finally {
      await worker.stop();
    }
    expect(result).toBe(43);

    expect(
      await backend.getWorkflowRun({ workflowRunId: handle.workflowRun.id }),
    ).toBeNull();
    expect((await backend.listWorkflowRuns({})).data).toEqual([]);
    expect(await lastingKeys(redis, namespaceId)).toEqual([]);
  });

  test("returns the finished run even when its chunks were removed with it", async () => {
    const backend = createBackend({
      redis,
      removeOnComplete: true,
      oversizedPayload: "chunk",
      maxPayloadBytes: 1024,
    });
    const input = "i".repeat(5000);
    const output = "o".repeat(5000);
    const run = await backend.createWorkflowRun({ ...newRun, input });
    const workerId = randomUUID();
    await backend.claimWorkflowRun({ workerId, leaseDurationMs: 1000 });
    const completed = await backend.completeWorkflowRun({
      workflowRunId: run.id,
      workerId,
      output,
    });
    // the output comes from the caller; chunked fields that went with the
    // run read as null
    expect(completed).toMatchObject({
      status: "completed",
      output,
      input: null,
    });
    expect(await backend.getWorkflowRun({ workflowRunId: run.id })).toBeNull();
  });

  test("an idempotency key of a removed run no longer dedupes", async () => {
    const backend = createBackend({ redis, removeOnComplete: true });
    const first = await backend.createWorkflowRun({
      ...newRun,
      idempotencyKey: "k",
    });
    const workerId = randomUUID();
    await backend.claimWorkflowRun({ workerId, leaseDurationMs: 1000 });
    await backend.completeWorkflowRun({
      workflowRunId: first.id,
      workerId,
      output: null,
    });
    const second = await backend.createWorkflowRun({
      ...newRun,
      idempotencyKey: "k",
    });
    expect(second.id).not.toBe(first.id);
    expect(second.status).toBe("pending");
  });
});
