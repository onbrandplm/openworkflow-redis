import type { Redis } from "@upstash/redis";

import { BackendCore } from "../backend.js";
import type { BackendOptions } from "../backend.js";
import { UpstashExecutor } from "./executor.js";

export type { BackendOptions, KeepRuns } from "../backend.js";
export { PayloadTooLargeError } from "../payload.js";
export {
  IdempotencyScope,
  IdempotencyStrategy,
  RunPriority,
} from "../options.js";
export type {
  AgingConfig,
  Duration,
  IdempotencyConfig,
  Priority,
  WorkflowConfig,
} from "../options.js";
export { UpstashExecutor } from "./executor.js";

/** Options of the Upstash REST transport. */
export type BackendUpstashOptions = BackendOptions & {
  /** `@upstash/redis` client. */
  redis: Redis;
};

/**
 * OpenWorkflow backend on Upstash Redis over its REST API. Suited to
 * starting runs, sending signals and reading results from edge and
 * serverless code. A worker can use it, but pays one HTTPS round trip per
 * call and cannot wait for work (`claimWaitMs` needs a TCP connection); run
 * workers on `openworkflow-redis/ioredis` against the same database instead.
 */
export class BackendUpstash extends BackendCore {
  constructor(options: BackendUpstashOptions) {
    const { redis, ...shared } = options;
    super(new UpstashExecutor(redis), shared);
  }
}
