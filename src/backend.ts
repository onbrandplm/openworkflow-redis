import type { RedisExecutor } from "./executor.js";
import { keys } from "./keys.js";
import type { Keys } from "./keys.js";
import { DEFAULT_NAMESPACE_ID } from "openworkflow/backend";

/** How many finished runs to keep, in BullMQ's shape. `age` is in seconds. */
export type KeepRuns = boolean | number | { age?: number; count?: number };

/** Options shared by every transport. */
export interface BackendOptions {
  namespaceId?: string;
  keyPrefix?: string;
  maxPayloadBytes?: number;
  oversizedPayload?: "error" | "chunk" | "replay";
  removeOnComplete?: KeepRuns;
  removeOnFail?: KeepRuns;
}

/** The Redis backend, independent of transport. */
export class BackendCore {
  protected readonly executor: RedisExecutor;
  protected readonly namespaceId: string;
  protected readonly keys: Keys;

  constructor(executor: RedisExecutor, options: BackendOptions) {
    this.executor = executor;
    this.namespaceId = options.namespaceId ?? DEFAULT_NAMESPACE_ID;
    this.keys = keys(options.keyPrefix ?? "ow", this.namespaceId);
  }

  upsertWorkflowSchedule(): never {
    throw new Error("not implemented");
  }

  getWorkflowSchedule(): never {
    throw new Error("not implemented");
  }

  listWorkflowSchedules(): never {
    throw new Error("not implemented");
  }

  pauseWorkflowSchedule(): never {
    throw new Error("not implemented");
  }

  deleteWorkflowSchedule(): never {
    throw new Error("not implemented");
  }

  enqueueScheduledRuns(): never {
    throw new Error("not implemented");
  }

  createWorkflowRun(): never {
    throw new Error("not implemented");
  }

  rerunWorkflowRun(): never {
    throw new Error("not implemented");
  }

  getWorkflowRun(): never {
    throw new Error("not implemented");
  }

  listWorkflowRuns(): never {
    throw new Error("not implemented");
  }

  countWorkflowRuns(): never {
    throw new Error("not implemented");
  }

  claimWorkflowRun(): never {
    throw new Error("not implemented");
  }

  extendWorkflowRunLease(): never {
    throw new Error("not implemented");
  }

  sleepWorkflowRun(): never {
    throw new Error("not implemented");
  }

  completeWorkflowRun(): never {
    throw new Error("not implemented");
  }

  failWorkflowRun(): never {
    throw new Error("not implemented");
  }

  rescheduleWorkflowRunAfterFailedStepAttempt(): never {
    throw new Error("not implemented");
  }

  cancelWorkflowRun(): never {
    throw new Error("not implemented");
  }

  createStepAttempt(): never {
    throw new Error("not implemented");
  }

  getStepAttempt(): never {
    throw new Error("not implemented");
  }

  listStepAttempts(): never {
    throw new Error("not implemented");
  }

  completeStepAttempt(): never {
    throw new Error("not implemented");
  }

  failStepAttempt(): never {
    throw new Error("not implemented");
  }

  setStepAttemptChildWorkflowRun(): never {
    throw new Error("not implemented");
  }

  sendSignal(): never {
    throw new Error("not implemented");
  }

  getSignalDelivery(): never {
    throw new Error("not implemented");
  }

  async stop(): Promise<void> {
    await this.executor.close();
  }
}
