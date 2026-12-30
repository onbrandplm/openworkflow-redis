import { randomUUID } from "node:crypto";

import type { CreateWorkflowRunParams } from "openworkflow/backend";
import { afterAll, describe, expect, test } from "vitest";

import type {
  BackendRedis,
  BackendRedisOptions,
} from "../src/ioredis/index.js";
import { createBackend, createRedis, lastingKeys } from "./support.js";

const base: Omit<CreateWorkflowRunParams, "workflowName"> = {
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

const workflows = {
  urgent: { priority: "Urgent" },
  high: { priority: "High" },
  low: { priority: "Low" },
} as const;

const add = (backend: BackendRedis, workflowName: string, extra = {}) =>
  backend.createWorkflowRun({ ...base, workflowName, ...extra });
const claim = (backend: BackendRedis, workerId: string = randomUUID()) =>
  backend.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 });
/** Claim until nothing is left; the workflow names in claim order. */
const drain = async (backend: BackendRedis): Promise<Array<string>> => {
  const names: Array<string> = [];
  for (;;) {
    const run = await claim(backend);
    if (!run) return names;
    names.push(run.workflowName);
  }
};

describe("priority", () => {
  const redis = createRedis();
  const open: Array<BackendRedis> = [];

  afterAll(async () => {
    await Promise.all(open.map((backend) => backend.stop()));
    await redis.quit();
  });

  const make = (options: Partial<BackendRedisOptions> = {}): BackendRedis => {
    const backend = createBackend({ workflows, ...options, redis });
    open.push(backend);
    return backend;
  };
  test("a higher priority is claimed first, whatever the creation order", async () => {
    const backend = make();
    for (const name of ["low", "normal", "urgent", "high"]) {
      await add(backend, name);
    }
    expect(await drain(backend)).toEqual(["urgent", "high", "normal", "low"]);
  });

  test("equal priorities are claimed in creation order", async () => {
    const backend = make();
    const made = [];
    for (let index = 0; index < 4; index++) {
      made.push((await add(backend, "high")).id);
      await sleep(2);
    }
    const claimed = [];
    for (let index = 0; index < 4; index++) {
      claimed.push((await claim(backend))?.id);
    }
    expect(claimed).toEqual(made);
  });

  test("a run is not claimed before it is due, whatever its priority", async () => {
    const backend = make();
    await add(backend, "urgent", {
      availableAt: new Date(Date.now() + 60_000),
    });
    await add(backend, "low");
    expect(await drain(backend)).toEqual(["low"]);
  });

  test("a resumed run of higher priority goes before a new run of lower priority", async () => {
    const backend = make();
    const workerId = randomUUID();
    const resumed = await add(backend, "high");
    await claim(backend, workerId);
    await backend.sleepWorkflowRun({
      workflowRunId: resumed.id,
      workerId,
      availableAt: new Date(Date.now() - 5000),
    });
    await add(backend, "normal");
    expect(await drain(backend)).toEqual(["high", "normal"]);
  });

  test("a child run takes its parent's priority when that is higher", async () => {
    const backend = make();
    const workerId = randomUUID();
    const parent = await add(backend, "urgent");
    await claim(backend, workerId);
    const step = await backend.createStepAttempt({
      workflowRunId: parent.id,
      workerId,
      stepName: "child",
      kind: "workflow",
      config: {},
      context: null,
    });
    await add(backend, "high");
    await add(backend, "normal", {
      parentStepAttemptNamespaceId: step.namespaceId,
      parentStepAttemptId: step.id,
    });
    // the child is a "normal" workflow, but its parent is urgent
    expect(await drain(backend)).toEqual(["normal", "high"]);
  });

  test("a scheduled run has its workflow's priority", async () => {
    const backend = make();
    await backend.upsertWorkflowSchedule({
      id: "s",
      workflowName: "urgent",
      input: null,
      cron: "* * * * *",
      timezone: "UTC",
    });
    await add(backend, "high");
    await backend.enqueueScheduledRuns({
      before: new Date(Date.now() + 120_000),
      limit: 10,
    });
    // due only once the schedule's time comes, so look at what was stored
    const [scheduled] = (
      await backend.listWorkflowRuns({ workflowName: "urgent" })
    ).data;
    const key = (await redis.keys(`*:run:${scheduled?.id ?? ""}`))[0] ?? "";
    expect(await redis.hget(key, "priority")).toBe("500");
  });

  describe("aging", () => {
    test("a waiting run gains priority and overtakes a newer, higher one", async () => {
      // 1000 points a second: a Low (50) run passes High (200) within 150 ms
      const backend = make({ aging: { rate: 1000 } });
      await add(backend, "low");
      await sleep(400);
      await add(backend, "high");
      expect(await drain(backend)).toEqual(["low", "high"]);
    });

    test("aging stops at maxPriority, so it never overtakes a priority above it", async () => {
      const backend = make({ aging: { rate: 1000 } });
      await add(backend, "low");
      await sleep(700);
      await add(backend, "urgent");
      expect(await drain(backend)).toEqual(["urgent", "low"]);
    });

    test("without a rate nothing ages", async () => {
      const backend = make();
      await add(backend, "low");
      await sleep(300);
      await add(backend, "high");
      expect(await drain(backend)).toEqual(["high", "low"]);
    });

    test("maxAge raises a run to maxPriority once it has waited that long", async () => {
      const backend = make({
        workflows: { ...workflows, patient: { priority: "Low", maxAge: 150 } },
      });
      await add(backend, "patient");
      await add(backend, "high");
      // not yet: High (200) is ahead of Low (50)
      expect((await claim(backend))?.workflowName).toBe("high");
      await add(backend, "high");
      await sleep(300);
      // raised to Highest (300)
      expect(await drain(backend)).toEqual(["patient", "high"]);
    });

    test("a run raised by maxAge starts over after it has run", async () => {
      const backend = make({
        workflows: {
          ...workflows,
          patient: { priority: "Low", maxAge: "2s" },
        },
      });
      const workerId = randomUUID();
      const run = await add(backend, "patient");
      await sleep(2300);
      // raised: it goes before a High run
      await add(backend, "high");
      expect((await claim(backend, workerId))?.id).toBe(run.id);
      await backend.sleepWorkflowRun({
        workflowRunId: run.id,
        workerId,
        availableAt: new Date(Date.now() - 20),
      });
      // back at Low, with two seconds to go before it is raised again
      expect(await drain(backend)).toEqual(["high", "patient"]);
    });
  });

  test("Normal runs use the queues 1.0.0 used", async () => {
    const namespaceId = randomUUID();
    const backend = make({ namespaceId });
    const run = await add(backend, "normal");
    expect(
      await redis.zscore(`{ow:${namespaceId}}:claim:pending`, run.id),
    ).not.toBeNull();
    expect(
      await redis.hget(`{ow:${namespaceId}}:run:${run.id}`, "priority"),
    ).toBeNull();
  });

  test("a run 1.0.0 stored, with no priority, is claimed as Normal", async () => {
    const namespaceId = randomUUID();
    const backend = make({ namespaceId });
    const legacy = await add(backend, "normal");
    await add(backend, "low");
    await add(backend, "high");
    expect((await drain(backend)).join(",")).toBe("high,normal,low");
    expect(legacy.status).toBe("pending");
  });

  test("retention leaves nothing behind for a prioritised run", async () => {
    const namespaceId = randomUUID();
    const backend = make({
      namespaceId,
      removeOnComplete: true,
      workflows: { urgent: { priority: "Urgent", maxAge: "1h" } },
    });
    const workerId = randomUUID();
    const run = await add(backend, "urgent");
    await claim(backend, workerId);
    await backend.completeWorkflowRun({
      workflowRunId: run.id,
      workerId,
      output: null,
    });
    // the next claim notices the level is no longer in use
    await claim(backend);
    expect(await lastingKeys(redis, namespaceId)).toEqual([]);
  });
});
