import assert from "node:assert";

import { OpenWorkflow } from "openworkflow";
import { afterAll, describe, expect, test } from "vitest";

import { createBackend, createRedis, finish, history } from "./support.js";

describe("reruns", () => {
  const redis = createRedis();

  afterAll(async () => {
    await redis.quit();
  });

  test("reruns from a step, copying earlier successful steps", async () => {
    const backend = createBackend({ redis });
    const client = new OpenWorkflow({ backend });
    const calls = { read: 0, write: 0 };
    let broken = true;
    const workflow = client.defineWorkflow<{ value: number }, number>(
      { name: "recover", version: "v1" },
      async ({ step, input }) => {
        const value = await step.run({ name: "read" }, () => {
          calls.read++;
          return input.value;
        });
        return await step.run(
          {
            name: "write",
            retryPolicy: { maximumAttempts: 2, initialInterval: "1ms" },
          },
          () => {
            calls.write++;
            if (broken) throw new Error("offline");
            return value;
          },
        );
      },
    );

    const original = await workflow.run({ value: 42 });
    const source = await finish(client, backend, original.workflowRun.id);
    expect(source.status).toBe("failed");
    const sourceHistory = await history(backend, source.id);
    const read = sourceHistory.find((step) => step.stepName === "read");
    assert.ok(read);

    broken = false;
    const rerun = await client.rerunWorkflowRun(source.id, {
      fromStep: "write",
    });
    expect(rerun).toMatchObject({
      input: { value: 42 },
      version: "v1",
      status: "pending",
      attempts: 0,
    });
    const copied = await history(backend, rerun.id);
    expect(copied).toEqual([
      { ...read, id: copied[0]?.id, workflowRunId: rerun.id },
    ]);
    expect(copied[0]?.id).not.toBe(read.id);

    await expect(finish(client, backend, rerun.id)).resolves.toMatchObject({
      status: "completed",
      output: 42,
    });
    expect(calls.read).toBe(1);
    expect(await history(backend, source.id)).toEqual(sourceHistory);
  });

  test("reruns a whole run without copying steps", async () => {
    const backend = createBackend({ redis });
    const client = new OpenWorkflow({ backend });
    let calls = 0;
    const workflow = client.defineWorkflow<null, number>(
      { name: "again" },
      async ({ step }) => await step.run({ name: "count" }, () => ++calls),
    );
    const original = await workflow.run(null);
    const source = await finish(client, backend, original.workflowRun.id);
    expect(source.output).toBe(1);

    const rerun = await client.rerunWorkflowRun(source.id);
    expect(await history(backend, rerun.id)).toEqual([]);
    await expect(finish(client, backend, rerun.id)).resolves.toMatchObject({
      status: "completed",
      output: 2,
    });
  });

  test("refuses to rerun a run that has not finished", async () => {
    const backend = createBackend({ redis });
    const client = new OpenWorkflow({ backend });
    const workflow = client.defineWorkflow<null, null>(
      { name: "pending" },
      () => Promise.resolve(null),
    );
    const handle = await workflow.run(null);
    await expect(
      backend.rerunWorkflowRun({
        workflowRunId: handle.workflowRun.id,
        fromStep: null,
        context: null,
      }),
    ).rejects.toThrow("Only finished workflow runs can be rerun");
  });
});
