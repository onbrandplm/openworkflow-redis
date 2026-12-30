import type { Cluster, Redis } from "ioredis";

import { BackendCore } from "../backend.js";
import type { BackendOptions } from "../backend.js";
import { IoredisExecutor } from "./executor.js";

export type { BackendOptions, KeepRuns } from "../backend.js";
export { IoredisExecutor } from "./executor.js";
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
  private readonly redis: Redis | Cluster;
  private checked = false;

  constructor(options: BackendRedisOptions) {
    const { redis, claimWaitMs, ...shared } = options;
    super(
      new IoredisExecutor(redis),
      shared,
      claimWaitMs === undefined ? {} : { claimWaitMs },
    );
    this.redis = redis;
  }

  /**
   * Read the server's eviction policy. Anything but `noeviction` lets Redis
   * delete workflow state when memory runs out.
   * @returns The policy and whether it is safe; `{ maxmemoryPolicy: null,
   * ok: true }` when the server does not allow CONFIG (managed Redis)
   */
  async checkConfiguration(): Promise<{
    maxmemoryPolicy: string | null;
    ok: boolean;
  }> {
    try {
      // safety: CONFIG GET replies [name, value].
      const reply = (await this.redis.config(
        "GET",
        "maxmemory-policy",
      )) as Array<string>;
      const policy = reply[1];
      if (typeof policy !== "string")
        return { maxmemoryPolicy: null, ok: true };
      return { maxmemoryPolicy: policy, ok: policy === "noeviction" };
    } catch {
      return { maxmemoryPolicy: null, ok: true };
    }
  }

  protected override async call(name: string, args: object): Promise<unknown> {
    if (!this.checked) {
      this.checked = true;
      // warn once, without holding up or failing the call
      void this.checkConfiguration().then(({ maxmemoryPolicy, ok }) => {
        if (!ok) {
          console.warn(
            `openworkflow-redis: maxmemory-policy is "${String(maxmemoryPolicy)}"; workflow state can be evicted. Set it to "noeviction".`,
          );
        }
        return ok;
      });
    }
    return await super.call(name, args);
  }
}
