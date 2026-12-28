import { randomUUID } from "node:crypto";

import type { CreateWorkflowRunParams } from "openworkflow/backend";
import { afterAll, describe, expect, test } from "vitest";

import { createBackend, createRedis, createUpstashBackend } from "./support.js";

const newRun: CreateWorkflowRunParams = {
  workflowName: "wf",
  version: "v1",
  idempotencyKey: "key",
  config: { a: [1, "two", null] },
  context: { nested: { deep: true } },
  input: { text: "héllo 😀", n: 1.5 },
  parentStepAttemptNamespaceId: null,
  parentStepAttemptId: null,
  availableAt: null,
  deadlineAt: new Date(Date.now() + 60_000),
};

describe("ioredis and Upstash REST on one database", () => {
  const redis = createRedis();

  afterAll(async () => {
    await redis.quit();
  });

  test("a run written through either transport reads the same through the other", async () => {
    const namespaceId = randomUUID();
    const tcp = createBackend({ redis, namespaceId });
    const rest = createUpstashBackend({ namespaceId });

    const viaRest = await rest.createWorkflowRun(newRun);
    expect(await tcp.getWorkflowRun({ workflowRunId: viaRest.id })).toEqual(
      viaRest,
    );

    const viaTcp = await tcp.createWorkflowRun({
      ...newRun,
      idempotencyKey: "other",
    });
    expect(await rest.getWorkflowRun({ workflowRunId: viaTcp.id })).toEqual(
      viaTcp,
    );
    expect((await rest.listWorkflowRuns({})).data).toEqual(
      (await tcp.listWorkflowRuns({})).data,
    );
  });

  test("a chunked run created over REST is executed over TCP", async () => {
    const namespaceId = randomUUID();
    const options = {
      namespaceId,
      oversizedPayload: "chunk" as const,
      maxPayloadBytes: 1024,
    };
    const tcp = createBackend({ redis, ...options });
    const rest = createUpstashBackend(options);
    const input = { text: "é".repeat(2560), list: ["123", '{"a":1}', "true"] };
    const output = { result: "ø".repeat(2560) };

    const created = await rest.createWorkflowRun({ ...newRun, input });
    const workerId = randomUUID();
    const claimed = await tcp.claimWorkflowRun({
      workerId,
      leaseDurationMs: 10_000,
    });
    expect(claimed?.id).toBe(created.id);
    expect(claimed?.input).toEqual(input);
    await tcp.completeWorkflowRun({
      workflowRunId: created.id,
      workerId,
      output,
    });

    await expect(
      rest.getWorkflowRun({ workflowRunId: created.id }),
    ).resolves.toMatchObject({
      status: "completed",
      input,
      output,
    });
  });

  test("a run created over REST wakes a worker waiting over TCP", async () => {
    const namespaceId = randomUUID();
    const tcp = createBackend({ redis, namespaceId, claimWaitMs: 5000 });
    const rest = createUpstashBackend({ namespaceId });
    const claim = tcp.claimWorkflowRun({
      workerId: randomUUID(),
      leaseDurationMs: 10_000,
    });

    const channel = `{ow:${namespaceId}}:wake`;
    const deadline = Date.now() + 15_000;
    for (;;) {
      // safety: PUBSUB NUMSUB replies [channel, count].
      const [, count] = (await redis.pubsub("NUMSUB", channel)) as [
        string,
        number,
      ];
      if (Number(count) > 0 || Date.now() > deadline) break;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    await new Promise((resolve) => setTimeout(resolve, 100));

    const createdAt = performance.now();
    const created = await rest.createWorkflowRun(newRun);
    expect((await claim)?.id).toBe(created.id);
    expect(performance.now() - createdAt).toBeLessThan(2500);
    await tcp.stop();
  });
});
