import type { Cluster, Redis } from "ioredis";

import { BackendCore } from "../backend.js";
import type { BackendOptions } from "../backend.js";
import { IoredisExecutor } from "./executor.js";

export type { BackendOptions, KeepRuns } from "../backend.js";
export { IoredisExecutor } from "./executor.js";
export { PayloadTooLargeError } from "../payload.js";

/** Options of the ioredis transport. */
export type BackendRedisOptions = BackendOptions & {
  /** ioredis client (Redis or Cluster). The backend never closes it. */
  redis: Redis | Cluster;
  /**
   * Longest an empty claim waits for work before returning, in milliseconds.
   * A waiting worker is woken the moment a run becomes claimable, instead of
   * finding it on its next poll. Uses one extra connection that the backend
   * opens and closes itself. Default 0 (off).
   */
  claimWaitMs?: number;
};

/** OpenWorkflow backend on Redis over ioredis (TCP). */
export class BackendRedis extends BackendCore {
  constructor(options: BackendRedisOptions) {
    const { redis, claimWaitMs, ...shared } = options;
    super(
      new IoredisExecutor(redis),
      shared,
      claimWaitMs === undefined ? {} : { claimWaitMs },
    );
  }
}
