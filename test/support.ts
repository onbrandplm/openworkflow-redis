import type { BackendOptions } from "../src/backend.js";
import { BackendRedis } from "../src/ioredis/index.js";
import type { BackendRedisOptions } from "../src/ioredis/index.js";
import { Redis } from "ioredis";
import { randomUUID } from "node:crypto";

/** Redis for the tests; `docker compose up -d` serves it on this port. */
export const REDIS_URL = process.env["REDIS_URL"] ?? "redis://localhost:6399";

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

export type { BackendOptions };
