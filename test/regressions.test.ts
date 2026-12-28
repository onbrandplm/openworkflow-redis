import { randomUUID } from "node:crypto";

import { Redis } from "ioredis";
import { OpenWorkflow } from "openworkflow";
import type { CreateWorkflowRunParams } from "openworkflow/backend";
import { afterAll, describe, expect, test } from "vitest";

import { createBackend, createRedis, finish, history } from "./support.js";
import { REDIS_URL } from "./support.js";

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
 * Poll until a condition holds.
 * @param condition - Returns a truthy value when done
 * @param timeoutMs - Longest wait
 * @returns The truthy value
 */
async function until<T>(
  condition: () => Promise<T> | T,
  timeoutMs = 10_000,
): Promise<T> {
  const deadline = performance.now() + timeoutMs;
  for (;;) {
    const value = await condition();
    if (value) return value;
    if (performance.now() > deadline) throw new Error("condition not met");
    await sleep(10);
  }
}

describe("review regressions", () => {
  const redis = createRedis();

  afterAll(async () => {
    await redis.quit();
  });

  test("a sleeping run resumes on time while other slots wait for work", async () => {
    const backend = createBackend({ redis, claimWaitMs: 5000 });
    const client = new OpenWorkflow({ backend });
    const nap = client.defineWorkflow({ name: "nap" }, async ({ step }) => {
      await step.sleep("nap", "500ms");
      return "rested";
    });
    const worker = client.newWorker({ concurrency: 2 });
    await worker.start();
    try {
      const started = performance.now();
      const handle = await nap.run();
      expect(await handle.result()).toBe("rested");
      // 6 s before the fix: the idle slot slept its whole claimWaitMs
      expect(performance.now() - started).toBeLessThan(3000);
    } finally {
      await backend.stop();
      await worker.stop();
    }
  });

  test("a delayed run created during a claim wait is claimed when due", async () => {
    const namespaceId = randomUUID();
    const worker = createBackend({ redis, namespaceId, claimWaitMs: 5000 });
    const producer = createBackend({ redis, namespaceId });
    try {
      const started = performance.now();
      const claim = worker.claimWorkflowRun({
        workerId: randomUUID(),
        leaseDurationMs: 30_000,
      });
      await sleep(300);
      const created = await producer.createWorkflowRun({
        ...newRun,
        availableAt: new Date(Date.now() + 400),
      });
      const run = await claim;
      expect(run?.id).toBe(created.id);
      expect(performance.now() - started).toBeLessThan(3000);
    } finally {
      await worker.stop();
      await producer.stop();
    }
  });

  test("a claim wait hears wake-ups through a client with a keyPrefix", async () => {
    const prefixed = new Redis(REDIS_URL, {
      maxRetriesPerRequest: 2,
      keyPrefix: "app:",
    });
    const namespaceId = randomUUID();
    const worker = createBackend({
      redis: prefixed,
      namespaceId,
      claimWaitMs: 5000,
    });
    const producer = createBackend({ redis: prefixed, namespaceId });
    try {
      const started = performance.now();
      const claim = worker.claimWorkflowRun({
        workerId: randomUUID(),
        leaseDurationMs: 30_000,
      });
      await sleep(500);
      const created = await producer.createWorkflowRun(newRun);
      const run = await claim;
      expect(run?.id).toBe(created.id);
      expect(performance.now() - started).toBeLessThan(3000);
    } finally {
      await worker.stop();
      await producer.stop();
      const found = await redis.keys(`app:{ow:${namespaceId}}:*`);
      if (found.length > 0) await redis.del(...found);
      await prefixed.quit();
    }
  });

  test("removing a canceled parent leaves its running child to finish", async () => {
    const backend = createBackend({ redis, removeOnFail: true });
    const client = new OpenWorkflow({ backend });
    let childStarted = false;
    let release: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const child = client.defineWorkflow({ name: "child" }, async ({ step }) => {
      await step.run({ name: "slow" }, async () => {
        childStarted = true;
        await gate;
        return 1;
      });
      return await step.run({ name: "after" }, () => "done");
    });
    const parent = client.defineWorkflow(
      { name: "parent" },
      async ({ step }) => await step.runWorkflow(child.workflow.spec),
    );
    const worker = client.newWorker({ concurrency: 2 });
    await worker.start();
    try {
      const handle = await parent.run();
      await until(() => childStarted);
      const [childRun] = (
        await backend.listWorkflowRuns({ workflowName: "child" })
      ).data;
      expect(childRun).toBeDefined();
      const childId = childRun?.id ?? "";

      await backend.cancelWorkflowRun({ workflowRunId: handle.workflowRun.id });
      expect(
        await backend.getWorkflowRun({ workflowRunId: handle.workflowRun.id }),
      ).toBeNull();
      expect(
        (await backend.getWorkflowRun({ workflowRunId: childId }))?.status,
      ).toBe("running");

      release?.();
      const finished = await until(async () => {
        const run = await backend.getWorkflowRun({ workflowRunId: childId });
        return run && run.status !== "running" && run.status !== "pending"
          ? run
          : null;
      });
      expect(finished?.output).toBe("done");
    } finally {
      release?.();
      await worker.stop();
      await backend.stop();
    }
  });

  test("names and keys that look like payload markers are plain strings", async () => {
    const backend = createBackend({ redis });
    const client = new OpenWorkflow({ backend });
    const workflow = client.defineWorkflow(
      { name: "@replay" },
      async ({ step }) => await step.run({ name: "@chunks:2" }, () => 7),
    );
    const handle = await workflow.run(undefined, {
      idempotencyKey: "@chunks:1",
    });
    const listed = (await backend.listWorkflowRuns({})).data;
    expect(listed.map((run) => run.idempotencyKey)).toEqual(["@chunks:1"]);
    expect(listed[0]?.workflowName).toBe("@replay");

    const run = await finish(client, backend, handle.workflowRun.id);
    expect(run.output).toBe(7);
    expect(
      (await history(backend, run.id)).map((attempt) => attempt.stepName),
    ).toEqual(["@chunks:2"]);
    await backend.stop();
  });
});
