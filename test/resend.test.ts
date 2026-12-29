import { randomUUID } from "node:crypto";

import type { CreateWorkflowRunParams } from "openworkflow/backend";
import { afterAll, describe, expect, test } from "vitest";

import { BackendCore } from "../src/backend.js";
import type { BackendOptions } from "../src/backend.js";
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

const get = (backend: BackendCore) =>
  backend.getWorkflowSchedule({ workflowScheduleId: "s" });

/**
 * Both Redis clients send a command again when its reply was lost: ioredis
 * after a reconnect, the REST client on a failed request. Either way the
 * same bytes reach Redis twice and the caller sees the second reply.
 */
describe("a command the client sends twice", () => {
  const redis = createRedis();
  const inner = new IoredisExecutor(redis);

  afterAll(async () => {
    await redis.quit();
  });

  /**
   * A backend whose executor runs the named script, and every plain
   * command, twice.
   * @param script - Script to send twice
   * @param options - Backend options
   * @param between - Runs after the first execution, before the second
   * @returns Backend
   */
  function resending(
    script: string,
    options: BackendOptions,
    between: () => Promise<void> = () => Promise.resolve(),
  ): BackendCore {
    const executor: RedisExecutor = {
      run: async (name, keyNames, args) => {
        if (name !== script) return await inner.run(name, keyNames, args);
        await inner.run(name, keyNames, args);
        await between();
        return await inner.run(name, keyNames, args);
      },
      batch: async (commands) => {
        await inner.batch(commands);
        return await inner.batch(commands);
      },
      close: () => Promise.resolve(),
    };
    return new BackendCore(executor, options);
  }

  test("a claim leases one run, and the second reply names it", async () => {
    const namespaceId = randomUUID();
    const plain = createBackend({ redis, namespaceId });
    const first = await plain.createWorkflowRun(newRun);
    const second = await plain.createWorkflowRun(newRun);
    const backend = resending("owClaimRuns", { namespaceId });

    const claimed = await backend.claimWorkflowRun({
      workerId: randomUUID(),
      leaseDurationMs: 30_000,
    });

    expect(claimed?.id).toBe(first.id);
    expect(claimed?.attempts).toBe(1);
    expect(
      (await plain.getWorkflowRun({ workflowRunId: second.id }))?.status,
    ).toBe("pending");
    await backend.stop();
    await plain.stop();
  });

  test("a create does not reset a run claimed in between", async () => {
    const namespaceId = randomUUID();
    const plain = createBackend({ redis, namespaceId });
    const workerId = randomUUID();
    const backend = resending("owCreateRun", { namespaceId }, async () => {
      await plain.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 });
    });

    const run = await backend.createWorkflowRun(newRun);

    expect(run.status).toBe("running");
    const stored = await plain.getWorkflowRun({ workflowRunId: run.id });
    expect(stored).toMatchObject({ status: "running", workerId, attempts: 1 });
    await backend.stop();
    await plain.stop();
  });

  test("a create does not bring back a run retention already removed", async () => {
    const namespaceId = randomUUID();
    const options = { namespaceId, removeOnComplete: true };
    const plain = createBackend({ redis, ...options });
    const workerId = randomUUID();
    const backend = resending("owCreateRun", options, async () => {
      const claimed = await plain.claimWorkflowRun({
        workerId,
        leaseDurationMs: 30_000,
      });
      await plain.completeWorkflowRun({
        workflowRunId: claimed?.id ?? "",
        workerId,
        output: null,
      });
    });

    const run = await backend.createWorkflowRun(newRun);

    expect(run.status).toBe("completed");
    expect(await plain.getWorkflowRun({ workflowRunId: run.id })).toBeNull();
    expect(
      await plain.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 }),
    ).toBeNull();
    await backend.stop();
    await plain.stop();
  });

  test("a create answered with an earlier run still names it once retention removed that run", async () => {
    const namespaceId = randomUUID();
    const options = { namespaceId, removeOnComplete: true };
    const plain = createBackend({ redis, ...options });
    const workerId = randomUUID();
    const keyed = { ...newRun, idempotencyKey: "once" };
    const earlier = await plain.createWorkflowRun(keyed);
    const backend = resending("owCreateRun", options, async () => {
      await plain.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 });
      await plain.completeWorkflowRun({
        workflowRunId: earlier.id,
        workerId,
        output: null,
      });
    });

    const run = await backend.createWorkflowRun(keyed);

    expect(run.id).toBe(earlier.id);
    expect(
      await plain.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 }),
    ).toBeNull();
    await backend.stop();
    await plain.stop();
  });

  test("a step create does not reset a step completed in between", async () => {
    const namespaceId = randomUUID();
    const plain = createBackend({ redis, namespaceId });
    const workerId = randomUUID();
    const run = await plain.createWorkflowRun(newRun);
    await plain.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 });
    const ids = { workflowRunId: run.id, workerId };
    const steps = async () =>
      (await plain.listStepAttempts({ workflowRunId: run.id, limit: 10 })).data;
    const backend = resending("owCreateStep", { namespaceId }, async () => {
      const [created] = await steps();
      await plain.completeStepAttempt({
        ...ids,
        stepAttemptId: created?.id ?? "",
        output: "done",
      });
    });

    const attempt = await backend.createStepAttempt({
      ...ids,
      stepName: "s",
      kind: "function",
      config: {},
      context: null,
    });

    expect(attempt).toMatchObject({ status: "completed", output: "done" });
    expect(await steps()).toMatchObject([
      { id: attempt.id, status: "completed", output: "done" },
    ]);
    await backend.stop();
    await plain.stop();
  });

  test("a signal is not delivered to a waiter that registered in between", async () => {
    const namespaceId = randomUUID();
    const plain = createBackend({ redis, namespaceId });
    const signal = `s-${randomUUID()}`;
    const waitFor = async () => {
      const workerId = randomUUID();
      const run = await plain.createWorkflowRun(newRun);
      await plain.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 });
      return await plain.createStepAttempt({
        workflowRunId: run.id,
        workerId,
        stepName: "wait",
        kind: "signal-wait",
        config: {},
        context: {
          kind: "signal-wait",
          signal,
          timeoutAt: new Date(Date.now() + 60_000).toISOString(),
        },
      });
    };
    const first = await waitFor();
    let second: Awaited<ReturnType<typeof waitFor>> | undefined;
    const backend = resending("owSendSignal", { namespaceId }, async () => {
      second = await waitFor();
    });

    const sent = await backend.sendSignal({
      signal,
      data: "go",
      idempotencyKey: null,
    });

    expect(sent.workflowRunIds).toEqual([first.workflowRunId]);
    expect(
      await plain.getSignalDelivery({ stepAttemptId: second?.id ?? "" }),
    ).toBeUndefined();
    // an idempotency key is remembered for a day, not for ever
    const again = { signal, data: "go", idempotencyKey: "k" };
    await waitFor();
    expect((await plain.sendSignal(again)).workflowRunIds).toHaveLength(2);
    expect((await plain.sendSignal(again)).workflowRunIds).toHaveLength(2);
    const [record] = await redis.keys(`{ow:${namespaceId}}:sigidem:*`);
    const ttl = await redis.pttl(record ?? "");
    expect(ttl).toBeGreaterThan(23 * 3_600_000);
    expect(ttl).toBeLessThanOrEqual(24 * 3_600_000);
    await backend.stop();
    await plain.stop();
  });

  test("a sleep does not take the run back from the slot that claimed it again", async () => {
    const namespaceId = randomUUID();
    const plain = createBackend({ redis, namespaceId });
    const workerId = randomUUID();
    const claim = () =>
      plain.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 });
    const run = await plain.createWorkflowRun(newRun);
    await claim();
    const backend = resending("owSleepRun", { namespaceId }, async () => {
      // a worker slot keeps its id, so the same id holds the run again
      expect((await claim())?.id).toBe(run.id);
    });

    await backend.sleepWorkflowRun({
      workflowRunId: run.id,
      workerId,
      // already due, even if the Redis clock runs a little behind this one
      availableAt: new Date(Date.now() - 5000),
    });

    expect(await plain.getWorkflowRun({ workflowRunId: run.id })).toMatchObject(
      { status: "running", workerId, attempts: 2 },
    );
    await backend.stop();
    await plain.stop();
  });

  test("a reschedule does not take the run back from the slot that claimed it again", async () => {
    const namespaceId = randomUUID();
    const plain = createBackend({ redis, namespaceId });
    const workerId = randomUUID();
    const claim = () =>
      plain.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 });
    const run = await plain.createWorkflowRun(newRun);
    await claim();
    const backend = resending("owRescheduleRun", { namespaceId }, async () => {
      expect((await claim())?.id).toBe(run.id);
    });

    await backend.rescheduleWorkflowRunAfterFailedStepAttempt({
      workflowRunId: run.id,
      workerId,
      // already due, even if the Redis clock runs a little behind this one
      availableAt: new Date(Date.now() - 5000),
      error: { message: "step failed" },
    });

    expect(await plain.getWorkflowRun({ workflowRunId: run.id })).toMatchObject(
      { status: "running", workerId, attempts: 2 },
    );
    await backend.stop();
    await plain.stop();
  });

  test("a heartbeat does not lengthen a lease taken since", async () => {
    const namespaceId = randomUUID();
    const plain = createBackend({ redis, namespaceId });
    const workerId = randomUUID();
    const run = await plain.createWorkflowRun(newRun);
    await plain.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 });
    const backend = resending("owExtendLease", { namespaceId }, async () => {
      await plain.sleepWorkflowRun({
        workflowRunId: run.id,
        workerId,
        availableAt: new Date(Date.now() - 5000),
      });
      await plain.claimWorkflowRun({ workerId, leaseDurationMs: 1000 });
    });

    await backend.extendWorkflowRunLease({
      workflowRunId: run.id,
      workerId,
      leaseDurationMs: 600_000,
    });

    const stored = await plain.getWorkflowRun({ workflowRunId: run.id });
    expect(stored?.availableAt?.getTime()).toBeLessThan(Date.now() + 60_000);
    await backend.stop();
    await plain.stop();
  });

  test("finishing a run twice reports the finished run both times", async () => {
    const namespaceId = randomUUID();
    const plain = createBackend({ redis, namespaceId });
    const workerId = randomUUID();
    const claim = () =>
      plain.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 });

    const done = await plain.createWorkflowRun(newRun);
    await claim();
    const completed = await resending("owCompleteRun", {
      namespaceId,
    }).completeWorkflowRun({ workflowRunId: done.id, workerId, output: "out" });
    expect(completed).toMatchObject({ status: "completed", output: "out" });

    const broken = await plain.createWorkflowRun(newRun);
    await claim();
    const failed = await resending("owFailRun", {
      namespaceId,
    }).failWorkflowRun({
      workflowRunId: broken.id,
      workerId,
      error: { message: "boom" },
      retryPolicy: {
        initialInterval: "1s",
        backoffCoefficient: 1,
        maximumInterval: "1s",
        maximumAttempts: 1,
      },
    });
    expect(failed.status).toBe("failed");
    await plain.stop();
  });

  describe("schedules", () => {
    const schedule = {
      id: "s",
      workflowName: "wf",
      input: null,
      cron: "* * * * *",
      timezone: "UTC",
    };

    test("an upsert does not overwrite a newer one", async () => {
      const namespaceId = randomUUID();
      const plain = createBackend({ redis, namespaceId });
      const backend = resending(
        "owUpsertSchedule",
        { namespaceId },
        async () => {
          await plain.upsertWorkflowSchedule({
            ...schedule,
            cron: "0 0 1 1 *",
          });
        },
      );

      const reply = await backend.upsertWorkflowSchedule(schedule);

      expect(reply.cron).toBe("0 0 1 1 *");
      expect((await get(plain))?.cron).toBe("0 0 1 1 *");
      await plain.stop();
    });

    test("an upsert with chunked input succeeds", async () => {
      const options = {
        namespaceId: randomUUID(),
        maxPayloadBytes: 256,
        oversizedPayload: "chunk" as const,
      };
      const input = "i".repeat(2000);

      const reply = await resending(
        "owUpsertSchedule",
        options,
      ).upsertWorkflowSchedule({ ...schedule, input });

      expect(reply.input).toBe(input);
    });

    test("a pause does not undo a resume made since", async () => {
      const namespaceId = randomUUID();
      const plain = createBackend({ redis, namespaceId });
      await plain.upsertWorkflowSchedule(schedule);
      const backend = resending(
        "owSetScheduleNext",
        { namespaceId },
        async () => {
          await plain.pauseWorkflowSchedule({
            workflowScheduleId: "s",
            paused: false,
          });
        },
      );

      const reply = await backend.pauseWorkflowSchedule({
        workflowScheduleId: "s",
        paused: true,
      });

      expect(reply.nextRunAt).not.toBeNull();
      expect((await get(plain))?.nextRunAt).not.toBeNull();
      await plain.stop();
    });

    test("a delete does not remove a schedule registered again since", async () => {
      const namespaceId = randomUUID();
      const plain = createBackend({ redis, namespaceId });
      await plain.upsertWorkflowSchedule(schedule);
      const backend = resending(
        "owDeleteSchedule",
        { namespaceId },
        async () => {
          await plain.upsertWorkflowSchedule(schedule);
        },
      );

      await backend.deleteWorkflowSchedule({ workflowScheduleId: "s" });

      expect(await get(plain)).toMatchObject({ id: "s" });
      expect(
        (await plain.listWorkflowSchedules({})).data.map((row) => row.id),
      ).toEqual(["s"]);
      await plain.stop();
    });

    test("enqueueing due runs reports the runs the first execution made", async () => {
      const namespaceId = randomUUID();
      const plain = createBackend({ redis, namespaceId });
      await plain.upsertWorkflowSchedule(schedule);

      const count = await resending("owEnqueueScheduled", {
        namespaceId,
      }).enqueueScheduledRuns({
        before: new Date(Date.now() + 120_000),
        limit: 10,
      });

      expect(count).toBe(1);
      expect((await plain.countWorkflowRuns()).pending).toBe(1);
      await plain.stop();
    });
  });

  test("chunked payloads survive every command being sent twice", async () => {
    const namespaceId = randomUUID();
    const options = {
      namespaceId,
      maxPayloadBytes: 256,
      oversizedPayload: "chunk" as const,
    };
    const plain = createBackend({ redis, ...options });
    const input = "i".repeat(2000);
    const output = "o".repeat(2000);
    const workerId = randomUUID();

    const run = await resending("owCreateRun", options).createWorkflowRun({
      ...newRun,
      input,
    });
    expect(run.input).toBe(input);
    expect((await plain.getWorkflowRun({ workflowRunId: run.id }))?.input).toBe(
      input,
    );

    await plain.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 });
    const ids = { workflowRunId: run.id, workerId };
    const attempt = await plain.createStepAttempt({
      ...ids,
      stepName: "s",
      kind: "function",
      config: {},
      context: null,
    });
    const completed = await resending(
      "owCompleteStep",
      options,
    ).completeStepAttempt({ ...ids, stepAttemptId: attempt.id, output });
    expect(completed.output).toBe(output);
    await plain.stop();
  });
});
