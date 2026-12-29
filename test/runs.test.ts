import { afterAll, describe, expect, test } from "vitest";

import { createBackend, createRedis } from "./support.js";

describe("workflow runs", () => {
  const redis = createRedis();

  afterAll(async () => {
    await redis.quit();
  });

  test("concurrent creates with one idempotency key make one run", async () => {
    const backend = createBackend({ redis });
    const runs = await Promise.all(
      Array.from({ length: 20 }, () =>
        backend.createWorkflowRun({
          workflowName: "wf",
          version: null,
          idempotencyKey: "same",
          config: {},
          context: null,
          input: null,
          parentStepAttemptNamespaceId: null,
          parentStepAttemptId: null,
          availableAt: null,
          deadlineAt: null,
        }),
      ),
    );
    expect(new Set(runs.map((run) => run.id)).size).toBe(1);
    expect((await backend.countWorkflowRuns()).pending).toBe(1);
  });
});
