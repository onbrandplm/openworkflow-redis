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
};

/** OpenWorkflow backend on Redis over ioredis (TCP). */
export class BackendRedis extends BackendCore {
  constructor(options: BackendRedisOptions) {
    super(new IoredisExecutor(options.redis), options);
  }
}
