import { randomUUID } from "node:crypto";

import { Redis as UpstashRedis } from "@upstash/redis";
import { Redis } from "ioredis";
import type { OpenWorkflow } from "openworkflow";
import { isTerminalStatus } from "openworkflow/backend";
import type { Backend, StepAttempt, WorkflowRun } from "openworkflow/backend";

import type { BackendOptions } from "../src/backend.js";
import { BackendRedis } from "../src/ioredis/index.js";
import type { BackendRedisOptions } from "../src/ioredis/index.js";
import { BackendUpstash } from "../src/upstash/index.js";
import type { BackendUpstashOptions } from "../src/upstash/index.js";

/** Redis for the tests; `docker compose up -d` serves it on this port. */
export const REDIS_URL = process.env["REDIS_URL"] ?? "redis://127.0.0.1:6399";

/**
 * Open a TCP connection to the test Redis.
 * @returns ioredis client
 */
export function createRedis(): Redis {
  return new Redis(REDIS_URL, { maxRetriesPerRequest: 2 });
}

/**
 * Create an ioredis backend on its own namespace.
 * @param overrides - Options to override; `redis` is required
 * @returns Backend
 */
export function createBackend(
  overrides: Partial<BackendRedisOptions> & { redis: Redis },
): BackendRedis {
  return new BackendRedis({ namespaceId: randomUUID(), ...overrides });
}

/** The REST proxy in front of the test Redis (`docker compose up -d`). */
export const UPSTASH_URL =
  process.env["UPSTASH_URL"] ?? "http://127.0.0.1:8079";
export const UPSTASH_TOKEN = process.env["UPSTASH_TOKEN"] ?? "local-token";

/**
 * Create an Upstash REST client for the test proxy.
 * @returns @upstash/redis client
 */
export function createUpstashRedis(): UpstashRedis {
  return new UpstashRedis({ url: UPSTASH_URL, token: UPSTASH_TOKEN });
}

/**
 * Create an Upstash REST backend on its own namespace.
 * @param overrides - Options to override
 * @returns Backend
 */
export function createUpstashBackend(
  overrides: Partial<BackendUpstashOptions> = {},
): BackendUpstash {
  return new BackendUpstash({
    redis: createUpstashRedis(),
    namespaceId: randomUUID(),
    ...overrides,
  });
}

/**
 * Delete every key of a namespace.
 * @param redis - ioredis client
 * @param namespaceId - Namespace to delete
 * @param keyPrefix - Key prefix the backend used
 */
export async function flushNamespace(
  redis: Redis,
  namespaceId: string,
  keyPrefix = "ow",
): Promise<void> {
  const found = await redis.keys(`{${keyPrefix}:${namespaceId}}:*`);
  if (found.length > 0) await redis.del(...found);
}

/**
 * Keys of a namespace that stay until something deletes them. Records of
 * commands the client might send again expire within a minute and are left out.
 * @param redis - ioredis client
 * @param namespaceId - Namespace to look in
 * @returns Keys without an expiry
 */
export async function lastingKeys(
  redis: Redis,
  namespaceId: string,
): Promise<Array<string>> {
  const found = await redis.keys(`{ow:${namespaceId}}:*`);
  const ttls = await Promise.all(found.map((key) => redis.pttl(key)));
  return found.filter((_key, index) => {
    const ttl = ttls[index] ?? -1;
    return ttl < 0 || ttl > 60_000;
  });
}

export type { BackendOptions };

/**
 * Tick a worker until the run reaches a final status.
 * @param client - OpenWorkflow client
 * @param backend - Backend
 * @param workflowRunId - Run to finish
 * @returns The finished run
 */
export async function finish(
  client: OpenWorkflow,
  backend: Backend,
  workflowRunId: string,
): Promise<WorkflowRun> {
  const worker = client.newWorker();
  const deadline = performance.now() + 10_000;
  try {
    while (performance.now() < deadline) {
      await worker.tick();
      const run = await backend.getWorkflowRun({ workflowRunId });
      if (run && isTerminalStatus(run.status)) return run;
      await new Promise((resolve) => {
        setTimeout(resolve, 5);
      });
    }
    throw new Error(`Workflow run ${workflowRunId} did not finish`);
  } finally {
    await worker.stop();
  }
}

/**
 * List a run's step attempts.
 * @param backend - Backend
 * @param workflowRunId - Run id
 * @returns Step attempts, oldest first
 */
export async function history(
  backend: Backend,
  workflowRunId: string,
): Promise<Array<StepAttempt>> {
  const result = await backend.listStepAttempts({ workflowRunId, limit: 1000 });
  return result.data;
}
