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

describe("claims and leases", () => {
  const redis = createRedis();

  afterAll(async () => {
    await redis.quit();
  });

  test("ten backends claiming one run at once: exactly one wins", async () => {
    const namespaceId = randomUUID();
    const backends = Array.from({ length: 10 }, () =>
      createBackend({ redis, namespaceId }),
    );
    const [first] = backends;
    await first?.createWorkflowRun(newRun);
    const claims = await Promise.all(
      backends.map((backend) =>
        backend.claimWorkflowRun({
          workerId: randomUUID(),
          leaseDurationMs: 10_000,
        }),
      ),
    );
    expect(claims.filter((run) => run !== null)).toHaveLength(1);
  });

  test("claims made in the same tick go out as one command", async () => {
    const inner = new IoredisExecutor(redis);
    const calls: Array<string> = [];
    const counting: RedisExecutor = {
      run: async (name, keys, args) => {
        calls.push(name);
        return await inner.run(name, keys, args);
      },
      batch: (commands) => inner.batch(commands),
      close: () => inner.close(),
    };
    const backend = new BackendCore(counting, { namespaceId: randomUUID() });
    for (let index = 0; index < 3; index++) {
      await backend.createWorkflowRun(newRun);
    }
    calls.length = 0;

    const workerIds = Array.from({ length: 10 }, () => randomUUID());
    const claims = await Promise.all(
      workerIds.map((workerId) =>
        backend.claimWorkflowRun({ workerId, leaseDurationMs: 10_000 }),
      ),
    );

    expect(calls).toEqual(["owClaimRuns"]);
    const claimed = claims.filter((run) => run !== null);
    expect(claimed).toHaveLength(3);
    expect(new Set(claimed.map((run) => run.id)).size).toBe(3);
    // every claimed run went to the slot that asked for it
    expect(
      claims.map(
        (run, index) => run === null || run.workerId === workerIds[index],
      ),
    ).toEqual(workerIds.map(() => true));
  });

  test("a worker that lost its lease cannot write; the new owner can", async () => {
    const backend = createBackend({ redis });
    const run = await backend.createWorkflowRun(newRun);
    const a = randomUUID();
    const b = randomUUID();

    const claimedByA = await backend.claimWorkflowRun({
      workerId: a,
      leaseDurationMs: 50,
    });
    expect(claimedByA?.id).toBe(run.id);
    await sleep(100);
    const claimedByB = await backend.claimWorkflowRun({
      workerId: b,
      leaseDurationMs: 10_000,
    });
    expect(claimedByB?.id).toBe(run.id);
    expect(claimedByB?.workerId).toBe(b);

    await expect(
      backend.completeWorkflowRun({
        workflowRunId: run.id,
        workerId: a,
        output: null,
      }),
    ).rejects.toThrow("Failed to mark workflow run completed");
    await expect(
      backend.extendWorkflowRunLease({
        workflowRunId: run.id,
        workerId: a,
        leaseDurationMs: 1000,
      }),
    ).rejects.toThrow("Failed to extend lease for workflow run");
    await expect(
      backend.sleepWorkflowRun({
        workflowRunId: run.id,
        workerId: a,
        availableAt: new Date(Date.now() + 1000),
      }),
    ).rejects.toThrow("Failed to sleep workflow run");

    const completed = await backend.completeWorkflowRun({
      workflowRunId: run.id,
      workerId: b,
      output: { ok: true },
    });
    expect(completed.status).toBe("completed");
    expect(completed.output).toEqual({ ok: true });
  });

  test("runs due at the same instant are claimed in creation order", async () => {
    const backend = createBackend({ redis });
    const due = new Date(Date.now() - 1000);
    const created = [];
    for (let index = 0; index < 5; index++) {
      created.push(
        await backend.createWorkflowRun({ ...newRun, availableAt: due }),
      );
      await sleep(3);
    }
    const claimedIds = [];
    for (let index = 0; index < 5; index++) {
      const run = await backend.claimWorkflowRun({
        workerId: randomUUID(),
        leaseDurationMs: 10_000,
      });
      claimedIds.push(run?.id);
    }
    expect(claimedIds).toEqual(created.map((run) => run.id));
  });
});
