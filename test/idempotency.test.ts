import { randomUUID } from "node:crypto";

import type {
  CreateWorkflowRunParams,
  WorkflowRun,
} from "openworkflow/backend";
import { afterAll, describe, expect, test } from "vitest";

import type {
  BackendRedis,
  BackendRedisOptions,
} from "../src/ioredis/index.js";
import type { IdempotencyConfig } from "../src/options.js";
import { createBackend, createRedis } from "./support.js";

const keyed: CreateWorkflowRunParams = {
  workflowName: "wf",
  version: null,
  idempotencyKey: "k",
  config: {},
  context: null,
  input: "first",
  parentStepAttemptNamespaceId: null,
  parentStepAttemptId: null,
  availableAt: null,
  deadlineAt: null,
};

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

const again = (backend: BackendRedis, extra = {}) =>
  backend.createWorkflowRun({ ...keyed, input: "second", ...extra });
const stored = (backend: BackendRedis, run: WorkflowRun) =>
  backend.getWorkflowRun({ workflowRunId: run.id });

describe("idempotency rules", () => {
  const redis = createRedis();
  const open: Array<BackendRedis> = [];

  afterAll(async () => {
    await Promise.all(open.map((backend) => backend.stop()));
    await redis.quit();
  });

  const make = (
    idempotency: IdempotencyConfig = {},
    options: Partial<BackendRedisOptions> = {},
  ): BackendRedis => {
    const backend = createBackend({ idempotency, ...options, redis });
    open.push(backend);
    return backend;
  };
  const workerId = randomUUID();
  const claim = (backend: BackendRedis) =>
    backend.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 });
  const complete = (backend: BackendRedis, run: WorkflowRun) =>
    backend.completeWorkflowRun({
      workflowRunId: run.id,
      workerId,
      output: null,
    });
  const fail = (backend: BackendRedis, run: WorkflowRun) =>
    backend.failWorkflowRun({
      workflowRunId: run.id,
      workerId,
      error: { message: "boom" },
      retryPolicy: {
        initialInterval: "1s",
        backoffCoefficient: 1,
        maximumInterval: "1s",
        maximumAttempts: 1,
      },
    });

  describe("ttl", () => {
    test("counts from when the run finished", async () => {
      const backend = make({ ttl: 300 });
      const first = await backend.createWorkflowRun(keyed);
      await claim(backend);
      await complete(backend, first);
      expect((await again(backend)).id).toBe(first.id);
      await sleep(450);
      expect((await again(backend)).id).not.toBe(first.id);
    });

    test("does not run out while the run is still going", async () => {
      const backend = make({ ttl: "100ms" });
      const first = await backend.createWorkflowRun(keyed);
      await claim(backend);
      await sleep(250);
      expect((await again(backend)).id).toBe(first.id);
    });

    test("a workflow can have its own", async () => {
      const backend = make(
        { ttl: "1h" },
        { workflows: { wf: { idempotency: { ttl: 200 } } } },
      );
      const first = await backend.createWorkflowRun(keyed);
      await claim(backend);
      await complete(backend, first);
      await sleep(350);
      expect((await again(backend)).id).not.toBe(first.id);
    });

    test("outlasts retention removing the run", async () => {
      const backend = make({}, { removeOnComplete: true });
      const first = await backend.createWorkflowRun(keyed);
      await claim(backend);
      await complete(backend, first);
      expect(await stored(backend, first)).toBeNull();

      const second = await again(backend);

      expect(second).toMatchObject({ id: first.id, status: "completed" });
      expect(await claim(backend)).toBeNull();
    });
  });

  describe("scope", () => {
    test("all: a failed run still counts", async () => {
      const backend = make();
      const first = await backend.createWorkflowRun(keyed);
      await claim(backend);
      await fail(backend, first);
      expect(await again(backend)).toMatchObject({
        id: first.id,
        status: "failed",
      });
    });

    test("completed: a completed run counts, a failed one does not", async () => {
      const backend = make({ scope: "completed" });
      const first = await backend.createWorkflowRun(keyed);
      await claim(backend);
      await fail(backend, first);
      const second = await again(backend);
      expect(second.id).not.toBe(first.id);
      await claim(backend);
      await complete(backend, second);
      expect((await again(backend)).id).toBe(second.id);
    });

    test("active: a running run counts, a finished one does not", async () => {
      const backend = make({ scope: "active" });
      const first = await backend.createWorkflowRun(keyed);
      await claim(backend);
      expect((await again(backend)).id).toBe(first.id);
      await complete(backend, first);
      expect((await again(backend)).id).not.toBe(first.id);
    });

    test("pending: only a run that has not started counts", async () => {
      const backend = make({ scope: "pending" });
      const first = await backend.createWorkflowRun(keyed);
      expect((await again(backend)).id).toBe(first.id);
      await claim(backend);
      const second = await again(backend);
      expect(second.id).not.toBe(first.id);
      // the first carries on untouched
      expect((await stored(backend, first))?.status).toBe("running");
      // and the key now stands for the second
      expect((await again(backend)).id).toBe(second.id);
    });
  });

  describe("strategy", () => {
    test("updatePending replaces a pending run's input and timing", async () => {
      const backend = make({ strategy: "updatePending" });
      const first = await backend.createWorkflowRun(keyed);
      const later = new Date(Date.now() + 3_600_000);

      const updated = await again(backend, { availableAt: later });

      expect(updated).toMatchObject({ id: first.id, input: "second" });
      expect(updated.availableAt?.getTime()).toBe(later.getTime());
      expect(await claim(backend)).toBeNull();
      expect((await backend.countWorkflowRuns()).pending).toBe(1);
    });

    test("updatePending leaves a running run alone", async () => {
      const backend = make({ strategy: "updatePending" });
      const first = await backend.createWorkflowRun(keyed);
      await claim(backend);
      expect(await again(backend)).toMatchObject({
        id: first.id,
        input: "first",
        status: "running",
      });
    });

    test("a run waiting for a retry has started, so it is not updated", async () => {
      const backend = make({ strategy: "updatePending" });
      const first = await backend.createWorkflowRun(keyed);
      await claim(backend);
      await backend.rescheduleWorkflowRunAfterFailedStepAttempt({
        workflowRunId: first.id,
        workerId,
        availableAt: new Date(Date.now() + 60_000),
        error: { message: "step failed" },
      });
      expect(await again(backend)).toMatchObject({
        id: first.id,
        input: "first",
        status: "pending",
      });
    });

    test("cancelAndReplace cancels a running run and starts a new one", async () => {
      const backend = make({ strategy: "cancelAndReplace" });
      const first = await backend.createWorkflowRun(keyed);
      await claim(backend);

      const second = await again(backend);

      expect(second).toMatchObject({ status: "pending", input: "second" });
      expect(second.id).not.toBe(first.id);
      expect((await stored(backend, first))?.status).toBe("canceled");
      // the replacement is pending, so the next request replaces it in turn
      expect((await stored(backend, second))?.status).toBe("pending");
    });

    test("cancelAndReplace returns a finished run", async () => {
      const backend = make({ strategy: "cancelAndReplace" });
      const first = await backend.createWorkflowRun(keyed);
      await claim(backend);
      await complete(backend, first);
      expect((await again(backend)).id).toBe(first.id);
    });

    test("supersede updates a pending run and replaces a running one", async () => {
      const backend = make({ strategy: "supersede" });
      const first = await backend.createWorkflowRun(keyed);
      expect(await again(backend)).toMatchObject({
        id: first.id,
        input: "second",
      });
      await claim(backend);
      const third = await again(backend, { input: "third" });
      expect(third.id).not.toBe(first.id);
      expect((await stored(backend, first))?.status).toBe("canceled");
    });
  });

  test("a run created by a parent step always returns the existing child", async () => {
    const backend = make({ scope: "pending", strategy: "cancelAndReplace" });
    const parent = await backend.createWorkflowRun({
      ...keyed,
      idempotencyKey: null,
    });
    await claim(backend);
    const step = await backend.createStepAttempt({
      workflowRunId: parent.id,
      workerId,
      stepName: "child",
      kind: "workflow",
      config: {},
      context: null,
    });
    const child = {
      ...keyed,
      workflowName: "child",
      parentStepAttemptNamespaceId: step.namespaceId,
      parentStepAttemptId: step.id,
    };
    const first = await backend.createWorkflowRun(child);
    await backend.claimWorkflowRun({
      workerId: randomUUID(),
      leaseDurationMs: 30_000,
    });

    expect(await backend.createWorkflowRun(child)).toMatchObject({
      id: first.id,
      status: "running",
    });
  });
});
