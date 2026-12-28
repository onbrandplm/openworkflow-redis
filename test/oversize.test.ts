import { randomUUID } from "node:crypto";

import type { Redis } from "ioredis";
import { OpenWorkflow } from "openworkflow";
import type {
  CreateWorkflowRunParams,
  WorkflowRun,
} from "openworkflow/backend";
import { afterAll, describe, expect, test } from "vitest";

import { BackendCore } from "../src/backend.js";
import type { BackendOptions } from "../src/backend.js";
import type { RedisCommand, RedisExecutor } from "../src/executor.js";
import { IoredisExecutor } from "../src/ioredis/executor.js";
import { PayloadTooLargeError } from "../src/ioredis/index.js";
import { UpstashExecutor } from "../src/upstash/executor.js";
import { createRedis, createUpstashRedis, finish, history } from "./support.js";

const MAX = 1024;
const big = (size: number): string => "é".repeat(size / 2);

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

const size = (args: ReadonlyArray<string | number>): number =>
  args.reduce<number>(
    (total, arg) => total + Buffer.byteLength(String(arg)),
    0,
  );

async function claimed(
  backend: BackendCore,
  params: CreateWorkflowRunParams = newRun,
): Promise<{ run: WorkflowRun; workerId: string }> {
  const run = await backend.createWorkflowRun(params);
  const workerId = randomUUID();
  await backend.claimWorkflowRun({ workerId, leaseDurationMs: 30_000 });
  return { run, workerId };
}

describe.each<[string, (redis: Redis) => RedisExecutor]>([
  ["ioredis", (redis) => new IoredisExecutor(redis)],
  ["Upstash REST", () => new UpstashExecutor(createUpstashRedis())],
])("oversized payloads (%s)", (_transport, makeExecutor) => {
  const redis = createRedis();
  const inner = makeExecutor(redis);

  afterAll(async () => {
    await redis.quit();
  });

  /** Sizes of every request, and a hook run before each script. */
  interface Recorded {
    sizes: Array<number>;
    beforeRun?: (name: string) => Promise<void>;
  }

  function recordingBackend(
    options: BackendOptions,
    recorded: Recorded = { sizes: [] },
  ): { backend: BackendCore; namespaceId: string; recorded: Recorded } {
    const executor: RedisExecutor = {
      run: async (name, keys, args) => {
        await recorded.beforeRun?.(name);
        recorded.sizes.push(size(args));
        return await inner.run(name, keys, args);
      },
      batch: async (commands: Array<RedisCommand>) => {
        recorded.sizes.push(size(commands.flat()));
        return await inner.batch(commands);
      },
      close: () => inner.close(),
    };
    const namespaceId = randomUUID();
    return {
      backend: new BackendCore(executor, {
        namespaceId,
        maxPayloadBytes: MAX,
        ...options,
      }),
      namespaceId,
      recorded,
    };
  }

  describe('"error" (default)', () => {
    test("rejects an oversized run input and writes nothing", async () => {
      const { backend } = recordingBackend({});
      const error: unknown = await backend
        .createWorkflowRun({ ...newRun, input: big(2048) })
        .catch((caught: unknown) => caught);
      expect(error).toBeInstanceOf(PayloadTooLargeError);
      expect(error).toMatchObject({ field: "input", maxPayloadBytes: MAX });
      expect((await backend.countWorkflowRuns()).pending).toBe(0);
    });

    test("rejects an oversized step output, run output and signal data", async () => {
      const { backend } = recordingBackend({});
      const { run, workerId } = await claimed(backend);
      const step = await backend.createStepAttempt({
        workflowRunId: run.id,
        workerId,
        stepName: "s",
        kind: "function",
        config: {},
        context: null,
      });
      await expect(
        backend.completeStepAttempt({
          workflowRunId: run.id,
          stepAttemptId: step.id,
          workerId,
          output: big(2048),
        }),
      ).rejects.toMatchObject({
        name: "PayloadTooLargeError",
        field: "output",
      });
      expect(
        (await backend.getStepAttempt({ stepAttemptId: step.id }))?.status,
      ).toBe("running");
      await expect(
        backend.completeWorkflowRun({
          workflowRunId: run.id,
          workerId,
          output: big(2048),
        }),
      ).rejects.toMatchObject({
        name: "PayloadTooLargeError",
        field: "output",
      });
      await expect(
        backend.sendSignal({
          signal: "x",
          data: big(2048),
          idempotencyKey: null,
        }),
      ).rejects.toMatchObject({ name: "PayloadTooLargeError", field: "data" });
    });

    test("stores a truncated error instead of rejecting a failure", async () => {
      const { backend } = recordingBackend({});
      const { run, workerId } = await claimed(backend);
      const failed = await backend.failWorkflowRun({
        workflowRunId: run.id,
        workerId,
        error: { name: "Error", message: "boom", stack: "s".repeat(5000) },
        retryPolicy: {
          initialInterval: "1s",
          backoffCoefficient: 2,
          maximumInterval: "1s",
          maximumAttempts: 1,
        },
      });
      expect(failed.status).toBe("failed");
      expect(failed.error).toEqual({ name: "Error", message: "boom" });
    });
  });

  describe('"chunk"', () => {
    test("round-trips oversized payloads without any oversized request", async () => {
      const { backend, namespaceId, recorded } = recordingBackend({
        oversizedPayload: "chunk",
      });
      const input = { text: big(5120) };
      const { run, workerId } = await claimed(backend, { ...newRun, input });
      expect(run.input).toEqual(input);
      expect(
        (await backend.getWorkflowRun({ workflowRunId: run.id }))?.input,
      ).toEqual(input);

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
      const data = { payload: big(5120) };
      await backend.sendSignal({ signal: "go", data, idempotencyKey: null });
      expect(
        await backend.getSignalDelivery({ stepAttemptId: step.id }),
      ).toEqual(data);

      const stepOutput = { out: big(5120) };
      const completedStep = await backend.completeStepAttempt({
        workflowRunId: run.id,
        stepAttemptId: step.id,
        workerId,
        output: stepOutput,
      });
      expect(completedStep.output).toEqual(stepOutput);
      expect((await history(backend, run.id))[0]?.output).toEqual(stepOutput);

      const output = [big(5120), 1, null];
      const completed = await backend.completeWorkflowRun({
        workflowRunId: run.id,
        workerId,
        output,
      });
      expect(completed.output).toEqual(output);
      const listed = await backend.listWorkflowRuns({});
      expect(listed.data[0]?.output).toEqual(output);
      expect(listed.data[0]?.input).toEqual(input);

      const chunkKeys = await redis.keys(`{ow:${namespaceId}}:*:chunk:*`);
      expect(chunkKeys.length).toBe(4);
      for (const key of chunkKeys) {
        for (const part of await redis.lrange(key, 0, -1)) {
          expect(Buffer.byteLength(part)).toBeLessThanOrEqual(MAX);
        }
      }
      expect(await redis.keys(`{ow:${namespaceId}}:stage:*`)).toEqual([]);
      // one part at most per request, plus ids and field names
      expect(Math.max(...recorded.sizes)).toBeLessThanOrEqual(MAX + 512);
    });

    test("keeps a request within the limit when several fields are each under it", async () => {
      const { backend, recorded } = recordingBackend({
        oversizedPayload: "chunk",
      });
      const params = {
        ...newRun,
        input: big(900),
        config: { c: big(900) },
        context: { x: big(900) },
      };
      const run = await backend.createWorkflowRun(params);
      expect(run).toMatchObject({
        input: params.input,
        config: params.config,
        context: params.context,
      });
      expect(Math.max(...recorded.sizes)).toBeLessThanOrEqual(MAX + 512);
    });

    test("rejects the write when a staged part went missing", async () => {
      const recorded: Parameters<typeof recordingBackend>[1] = { sizes: [] };
      const { backend, namespaceId } = recordingBackend(
        { oversizedPayload: "chunk" },
        recorded,
      );
      recorded.beforeRun = async (name) => {
        if (name !== "owCreateRun") return;
        const staged = await redis.keys(`{ow:${namespaceId}}:stage:*`);
        if (staged.length > 0) await redis.del(...staged);
      };
      await expect(
        backend.createWorkflowRun({ ...newRun, input: big(5120) }),
      ).rejects.toThrow("chunk upload incomplete");
      expect((await backend.countWorkflowRuns()).pending).toBe(0);
      expect(await redis.keys(`{ow:${namespaceId}}:run:*`)).toEqual([]);
    });

    test("a rerun that copies nothing leaves the source's chunks alone", async () => {
      const { backend, namespaceId } = recordingBackend({
        oversizedPayload: "chunk",
      });
      const { run, workerId } = await claimed(backend);
      const step = await backend.createStepAttempt({
        workflowRunId: run.id,
        workerId,
        stepName: "s",
        kind: "function",
        config: { c: big(5120) },
        context: null,
      });
      expect(
        await redis.keys(`{ow:${namespaceId}}:step:${step.id}:chunk:*`),
      ).toHaveLength(1);
      await backend.completeStepAttempt({
        workflowRunId: run.id,
        stepAttemptId: step.id,
        workerId,
        output: big(5120),
      });
      await backend.failWorkflowRun({
        workflowRunId: run.id,
        workerId,
        error: { message: "x" },
        retryPolicy: {
          initialInterval: "1s",
          backoffCoefficient: 2,
          maximumInterval: "1s",
          maximumAttempts: 1,
        },
      });
      const rerun = await backend.rerunWorkflowRun({
        workflowRunId: run.id,
        fromStep: null,
        context: null,
      });
      expect(rerun.status).toBe("pending");
      // the source's chunks are untouched by a rerun that copies nothing
      expect(
        await redis.keys(`{ow:${namespaceId}}:step:${step.id}:chunk:*`),
      ).toHaveLength(2);
    });
    test("a rerun copies the chunks of the steps it keeps", async () => {
      const { backend } = recordingBackend({ oversizedPayload: "chunk" });
      const client = new OpenWorkflow({ backend });
      let broken = true;
      const workflow = client.defineWorkflow<null, number>(
        { name: "chunked-rerun" },
        async ({ step }) => {
          const value = await step.run({ name: "read" }, () => big(5120));
          return await step.run(
            { name: "write", retryPolicy: { maximumAttempts: 1 } },
            () => {
              if (broken) throw new Error("offline");
              return value.length;
            },
          );
        },
      );
      const handle = await workflow.run(null);
      const source = await finish(client, backend, handle.workflowRun.id);
      expect(source.status).toBe("failed");

      broken = false;
      const rerun = await client.rerunWorkflowRun(source.id, {
        fromStep: "write",
      });
      const copied = await history(backend, rerun.id);
      expect(copied.map((step) => [step.stepName, step.output])).toEqual([
        ["read", big(5120)],
      ]);
      await expect(finish(client, backend, rerun.id)).resolves.toMatchObject({
        status: "completed",
        output: big(5120).length,
      });
      // the source still has its own copy
      expect((await history(backend, source.id))[0]?.output).toBe(big(5120));
    });
  });

  describe('"replay"', () => {
    test("re-runs a step whose output was too large to store", async () => {
      const { backend } = recordingBackend({ oversizedPayload: "replay" });
      const client = new OpenWorkflow({ backend });
      let calls = 0;
      const workflow = client.defineWorkflow<null, number>(
        { name: "replay" },
        async ({ step }) => {
          const value = await step.run({ name: "big" }, () => {
            calls++;
            return "x".repeat(5000);
          });
          await step.sleep("pause", "100ms");
          return value.length;
        },
      );
      const handle = await workflow.run(null);
      const done = await finish(client, backend, handle.workflowRun.id);
      expect(done).toMatchObject({ status: "completed", output: 5000 });
      expect(calls).toBe(2);
      // replayed attempts are hidden from step listings
      expect(
        (await history(backend, done.id)).map((step) => step.stepName),
      ).toEqual(["pause"]);
    });

    test("returns the real output to the caller and stores none", async () => {
      const { backend } = recordingBackend({ oversizedPayload: "replay" });
      const { run, workerId } = await claimed(backend);
      const step = await backend.createStepAttempt({
        workflowRunId: run.id,
        workerId,
        stepName: "s",
        kind: "function",
        config: {},
        context: null,
      });
      const completed = await backend.completeStepAttempt({
        workflowRunId: run.id,
        stepAttemptId: step.id,
        workerId,
        output: big(5120),
      });
      expect(completed).toMatchObject({
        status: "completed",
        output: big(5120),
      });
      await expect(
        backend.getStepAttempt({ stepAttemptId: step.id }),
      ).resolves.toMatchObject({
        status: "completed",
        output: null,
      });
      expect(await history(backend, run.id)).toEqual([]);
    });

    test("still rejects oversized payloads other than step outputs", async () => {
      const { backend } = recordingBackend({ oversizedPayload: "replay" });
      await expect(
        backend.createWorkflowRun({ ...newRun, input: big(2048) }),
      ).rejects.toBeInstanceOf(PayloadTooLargeError);
      await sleep(0);
    });
  });
});
