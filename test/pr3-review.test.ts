import { randomUUID } from "node:crypto";

import type { CreateWorkflowRunParams } from "openworkflow/backend";
import { afterAll, describe, expect, test } from "vitest";

import type {
  BackendRedis,
  BackendRedisOptions,
} from "../src/ioredis/index.js";
import { createBackend, createRedis } from "./support.js";

const base: CreateWorkflowRunParams = {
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

/** What the backend keeps to itself, for tests that need to interleave. */
interface Internals {
  call(name: string, args: Record<string, unknown>): Promise<unknown>;
  claimMany(
    requests: Array<{ workerId: string; leaseDurationMs: number }>,
  ): Promise<{ runs: Array<{ workflowName: string }> }>;
  executor: { batch(commands: Array<Array<unknown>>): Promise<Array<unknown>> };
}

const internals = (backend: BackendRedis): Internals =>
  // safety: test-only access to protected members.
  backend as unknown as Internals;

describe("review of priority and idempotency", () => {
  const redis = createRedis();
  const open: Array<BackendRedis> = [];

  afterAll(async () => {
    await Promise.all(open.map((backend) => backend.stop()));
    await redis.quit();
  });

  const make = (options: Partial<BackendRedisOptions> = {}): BackendRedis => {
    const backend = createBackend({ ...options, redis });
    open.push(backend);
    return backend;
  };
  const runKey = async (id: string): Promise<string> =>
    (await redis.keys(`*:run:${id}`))[0] ?? "";
  const idemKey = async (namespaceId: string): Promise<string> =>
    (await redis.keys(`*${namespaceId}*:idem:*:k`))[0] ?? "";

  test("a child run is found again for as long as it exists, whatever the ttl", async () => {
    const backend = make({ idempotency: { ttl: 100 } });
    const workerId = randomUUID();
    const parent = await backend.createWorkflowRun(base);
    await claim(backend, workerId);
    const step = await backend.createStepAttempt({
      workflowRunId: parent.id,
      workerId,
      stepName: "child",
      kind: "workflow",
      config: {},
      context: null,
    });
    const child = {
      ...base,
      workflowName: "child",
      idempotencyKey: "k",
      parentStepAttemptNamespaceId: step.namespaceId,
      parentStepAttemptId: step.id,
    };
    const first = await backend.createWorkflowRun(child);
    const childWorker = randomUUID();
    await claim(backend, childWorker);
    await backend.completeWorkflowRun({
      workflowRunId: first.id,
      workerId: childWorker,
      output: null,
    });
    await sleep(300);
    // the parent's step retries after the ttl: still the same child
    expect((await backend.createWorkflowRun(child)).id).toBe(first.id);
  });

  test("every run past its maxAge is raised before lower work is claimed", async () => {
    const backend = make({
      workflows: {
        high: { priority: "High" },
        patient: { priority: "Low", maxAge: 100 },
      },
    });
    const patients = 120;
    for (let index = 0; index < patients; index++) {
      await backend.createWorkflowRun({ ...base, workflowName: "patient" });
    }
    await backend.createWorkflowRun({ ...base, workflowName: "high" });
    await sleep(250);
    const { runs } = await internals(backend).claimMany(
      Array.from({ length: patients + 1 }, () => ({
        workerId: randomUUID(),
        leaseDurationMs: 30_000,
      })),
    );
    expect(runs.map((run) => run.workflowName).indexOf("high")).toBe(patients);
  });

  test("a level with nothing queued is dropped from the levels in use", async () => {
    const namespaceId = randomUUID();
    const backend = make({
      namespaceId,
      workflows: { high: { priority: "High" } },
    });
    const run = await backend.createWorkflowRun({
      ...base,
      workflowName: "high",
    });
    const [levels = ""] = await redis.keys(`*${namespaceId}*:claim:levels`);
    const workerId = randomUUID();
    await claim(backend, workerId);
    // the run is leased, so its level still has work
    expect(await redis.zcard(levels)).toBe(1);
    await backend.completeWorkflowRun({
      workflowRunId: run.id,
      workerId,
      output: null,
    });
    expect(await claim(backend)).toBeNull();
    expect(await redis.zcard(levels)).toBe(0);
  });

  test("turning the rules on adopts a keyed run that 1.0.0 created", async () => {
    const namespaceId = randomUUID();
    const before = make({ namespaceId });
    const after = make({ namespaceId, idempotency: { ttl: "1h" } });
    const keyed = { ...base, idempotencyKey: "k" };
    const first = await before.createWorkflowRun(keyed);
    const key = await idemKey(namespaceId);
    // 1.0.0: a day from creation
    expect(await redis.pttl(key)).toBeGreaterThan(0);

    expect((await after.createWorkflowRun(keyed)).id).toBe(first.id);
    // adopted: no expiry while the run is going
    expect(await redis.pttl(key)).toBe(-1);

    const workerId = randomUUID();
    await claim(after, workerId);
    await after.completeWorkflowRun({
      workflowRunId: first.id,
      workerId,
      output: null,
    });
    // and the configured ttl from when it finished
    const left = await redis.pttl(key);
    expect(left).toBeGreaterThan(3_500_000);
    expect(left).toBeLessThanOrEqual(3_600_000);
  });

  test("an adopted run that finished gets the ttl from when it finished", async () => {
    const namespaceId = randomUUID();
    const before = make({ namespaceId });
    const after = make({ namespaceId, idempotency: { ttl: 300 } });
    const keyed = { ...base, idempotencyKey: "k" };
    const first = await before.createWorkflowRun(keyed);
    const workerId = randomUUID();
    await claim(before, workerId);
    await before.completeWorkflowRun({
      workflowRunId: first.id,
      workerId,
      output: null,
    });
    expect((await after.createWorkflowRun(keyed)).id).toBe(first.id);
    await sleep(450);
    expect((await after.createWorkflowRun(keyed)).id).not.toBe(first.id);
  });

  test("a chunked input read while it is replaced is one input or the other", async () => {
    const namespaceId = randomUUID();
    const options = {
      namespaceId,
      oversizedPayload: "chunk",
      maxPayloadBytes: 256,
      idempotency: { strategy: "updatePending" },
    } as const;
    const reader = make(options);
    const writer = make(options);
    const keyed = { ...base, idempotencyKey: "k" };
    const first = "a".repeat(2000);
    const second = "b".repeat(2000);
    const run = await reader.createWorkflowRun({ ...keyed, input: first });

    // replace the input after the reader fetched its first part
    const { executor } = internals(reader);
    const batch = executor.batch.bind(executor);
    let replaced = false;
    executor.batch = async (commands) => {
      const result = await batch(commands);
      const reads = commands.some(
        ([name, key]) => name === "HGET" && String(key).includes(":chunk:"),
      );
      if (reads && !replaced) {
        replaced = true;
        await writer.createWorkflowRun({ ...keyed, input: second });
      }
      return result;
    };

    const read = await reader.getWorkflowRun({ workflowRunId: run.id });
    expect(replaced).toBe(true);
    expect([first, second]).toContain(read?.input);
  });

  test("updating a pending run that maxAge raised starts its wait over", async () => {
    const backend = make({
      idempotency: { strategy: "updatePending" },
      workflows: {
        urgent: { priority: "Urgent" },
        high: { priority: "High" },
        patient: { priority: "Low", maxAge: 100 },
      },
    });
    const keyed = { ...base, workflowName: "patient", idempotencyKey: "k" };
    const patient = await backend.createWorkflowRun(keyed);
    await backend.createWorkflowRun({ ...base, workflowName: "urgent" });
    await sleep(250);
    // the Urgent run is claimed; the same claim raises the patient one
    expect((await claim(backend))?.workflowName).toBe("urgent");
    expect(await redis.hget(await runKey(patient.id), "boostedTo")).toBe("300");

    // rescheduled to now: it waits from here, at its own priority
    expect((await backend.createWorkflowRun(keyed)).id).toBe(patient.id);
    await backend.createWorkflowRun({ ...base, workflowName: "high" });
    expect(await drain(backend)).toEqual(["high", "patient"]);
  });

  test("a replaced run is not remembered for the whole ttl", async () => {
    const namespaceId = randomUUID();
    const backend = make({
      namespaceId,
      idempotency: { ttl: "1h", strategy: "cancelAndReplace" },
      removeOnFail: true,
    });
    const keyed = { ...base, idempotencyKey: "k" };
    const first = await backend.createWorkflowRun(keyed);
    const second = await backend.createWorkflowRun(keyed);
    expect(second.id).not.toBe(first.id);

    const [gone] = await redis.keys(`*:gone:${first.id}`);
    // at most the short window in which the create may be sent again
    const kept = gone === undefined ? 0 : await redis.pttl(gone);
    expect(kept).toBeLessThanOrEqual(60_000);
    const key = await idemKey(namespaceId);
    expect(await redis.get(key)).toBe(second.id);
    expect(await redis.pttl(key)).toBe(-1);
  });

  test("a schedule whose workflow changed since it was read is not enqueued", async () => {
    const namespaceId = randomUUID();
    const backend = make({
      namespaceId,
      workflows: { urgent: { priority: "Urgent" } },
    });
    const schedule = {
      id: "s",
      workflowName: "urgent",
      input: null,
      cron: "* * * * *",
      timezone: "UTC",
    };
    await backend.upsertWorkflowSchedule(schedule);
    const before = String(Date.now() + 120_000);
    const { call } = internals(backend);
    // safety: owDueSchedules replies with rows.
    const due = (await call.call(backend, "owDueSchedules", {
      before,
      limit: 10,
    })) as { rows: Array<Record<string, string>> };
    const [row] = due.rows;
    // the schedule now starts another workflow
    await backend.upsertWorkflowSchedule({ ...schedule, workflowName: "wf" });

    const count = await call.call(backend, "owEnqueueScheduled", {
      before,
      namespaceId,
      items: [
        {
          id: "s",
          expectNext: row?.["nextRunAt"],
          cron: row?.["cron"],
          timezone: row?.["timezone"],
          workflowName: row?.["workflowName"],
          next: String(Date.now() + 180_000),
          runId: randomUUID(),
          priority: "500",
        },
      ],
    });
    expect(Number(count)).toBe(0);
    expect((await backend.listWorkflowRuns({})).data).toEqual([]);
  });
});
