import { Redis } from "ioredis";
import { OpenWorkflow } from "openworkflow";
import { BackendRedis } from "openworkflow-redis/ioredis";

/** The Redis from the repository's compose file. */
export const REDIS_URL = process.env["REDIS_URL"] ?? "redis://127.0.0.1:6399";

export const redis = new Redis(REDIS_URL, { maxRetriesPerRequest: null });

export const backend = new BackendRedis({
  redis,
  namespaceId: "examples",
  // idle workers wait for a wake-up instead of polling
  claimWaitMs: 5000,
  // payloads over 256 KiB are split instead of rejected
  maxPayloadBytes: 256 * 1024,
  oversizedPayload: "chunk",
  // keep the dashboard useful without filling Redis
  removeOnComplete: { age: 3600, count: 500 },
  removeOnFail: { age: 24 * 3600 },
});

export const ow = new OpenWorkflow({ backend });

/** Close the backend and the Redis connection. */
export async function shutdown(): Promise<void> {
  await backend.stop();
  redis.disconnect();
}
