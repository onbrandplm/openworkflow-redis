import { ClaimBatcher } from "./claim.js";
import type { ClaimManyResult, ClaimRequest } from "./claim.js";
import type { RedisExecutor } from "./executor.js";
import { keys } from "./keys.js";
import type { Keys } from "./keys.js";
import { encodeError, encodePayload } from "./payload.js";
import type { OversizedPolicy } from "./payload.js";
import {
  asRow,
  asRows,
  rowToStepAttempt,
  rowToWorkflowRun,
  rowToWorkflowSchedule,
} from "./rows.js";
import type { Row } from "./rows.js";
import { randomUUID } from "node:crypto";
import {
  buildPaginatedResponse,
  computeFailedWorkflowRunUpdate,
  decodeListCursor,
  DEFAULT_NAMESPACE_ID,
  DEFAULT_PAGINATION_PAGE_SIZE,
  DEFAULT_RUN_IDEMPOTENCY_PERIOD_MS,
  isTerminalStatus,
  requireRow,
  resolveCancelWorkflowRunConflict,
  toWorkflowRunCounts,
} from "openworkflow/backend";
import type {
  Backend,
  CancelWorkflowRunParams,
  ClaimWorkflowRunParams,
  CompleteStepAttemptParams,
  CompleteWorkflowRunParams,
  CreateStepAttemptParams,
  CreateWorkflowRunParams,
  EnqueueScheduledRunsParams,
  ExtendWorkflowRunLeaseParams,
  FailStepAttemptParams,
  FailWorkflowRunParams,
  GetSignalDeliveryParams,
  GetStepAttemptParams,
  GetWorkflowRunParams,
  JsonValue,
  ListStepAttemptsParams,
  ListWorkflowRunsParams,
  PaginatedResponse,
  PaginationOptions,
  RerunWorkflowRunParams,
  RescheduleWorkflowRunAfterFailedStepAttemptParams,
  SendSignalParams,
  SerializedError,
  SendSignalResult,
  SetStepAttemptChildWorkflowRunParams,
  SleepWorkflowRunParams,
  StepAttempt,
  WorkflowRun,
  WorkflowRunCounts,
  WorkflowSchedule,
  WorkflowScheduleDefinition,
  WorkflowScheduleIdParams,
} from "openworkflow/backend";

/** How many finished runs to keep, in BullMQ's shape. `age` is in seconds. */
export type KeepRuns = boolean | number | { age?: number; count?: number };

/** Options shared by every transport. */
export interface BackendOptions {
  /** Namespace of this backend's runs. Default `"default"`. */
  namespaceId?: string;
  /** First part of every key. Default `"ow"`. */
  keyPrefix?: string;
  /** Largest payload stored in one piece, in bytes. Default 1 MiB. */
  maxPayloadBytes?: number;
  /** What to do with a larger payload. Default `"error"`. */
  oversizedPayload?: OversizedPolicy;
  /** Which completed runs to keep. Default: all. */
  removeOnComplete?: KeepRuns;
  /** Which failed and canceled runs to keep. Default: all. */
  removeOnFail?: KeepRuns;
}

/** A payload field as scripts take it: JSON text, or absent for null. */
type FieldValue = string | undefined;

const DEFAULT_MAX_PAYLOAD_BYTES = 1_048_576;

/** The Redis backend, independent of transport. */
export class BackendCore implements Backend {
  protected readonly executor: RedisExecutor;
  protected readonly namespaceId: string;
  protected readonly keys: Keys;
  protected readonly maxPayloadBytes: number;
  protected readonly oversizedPayload: OversizedPolicy;
  protected readonly keyPrefix: string;
  protected readonly claims: ClaimBatcher;

  constructor(executor: RedisExecutor, options: BackendOptions) {
    this.executor = executor;
    this.namespaceId = options.namespaceId ?? DEFAULT_NAMESPACE_ID;
    this.keyPrefix = options.keyPrefix ?? "ow";
    this.keys = keys(this.keyPrefix, this.namespaceId);
    this.claims = new ClaimBatcher((requests) => this.claimMany(requests));
    this.maxPayloadBytes = options.maxPayloadBytes ?? DEFAULT_MAX_PAYLOAD_BYTES;
    this.oversizedPayload = options.oversizedPayload ?? "error";
  }

  // ---- plumbing -----------------------------------------------------------

  /**
   * Run a script on this namespace.
   * @param name - Script name
   * @param args - The script's JSON argument
   * @returns Parsed reply
   */
  protected async call(name: string, args: object): Promise<unknown> {
    return await this.executor.run(name, [this.keys.p], [JSON.stringify(args)]);
  }

  /**
   * Encode a payload field, applying the size policy.
   * @param field - Field name
   * @param value - Payload
   * @returns JSON text, or undefined for null
   */
  // oxlint-disable-next-line typescript/require-await -- chunk uploads will await
  protected async encode(
    field: string,
    value: JsonValue | null | undefined,
  ): Promise<FieldValue> {
    if (value === null || value === undefined) return undefined;
    const encoded = encodePayload(field, value, {
      maxPayloadBytes: this.maxPayloadBytes,
      policy: "error",
      replayAllowed: false,
    });
    if (encoded.kind !== "inline") throw new Error("unreachable");
    return encoded.value;
  }

  /**
   * Encode an error; errors over the limit are truncated, never rejected.
   * @param error - Serialized error
   * @returns JSON text within the limit
   */
  protected encodeError(error: Readonly<SerializedError>): string {
    return encodeError(error, this.maxPayloadBytes);
  }

  // oxlint-disable-next-line typescript/require-await -- chunk reads will await
  protected async toRun(row: Row): Promise<WorkflowRun> {
    return rowToWorkflowRun(row);
  }

  // oxlint-disable-next-line typescript/require-await -- chunk reads will await
  protected async toStep(row: Row): Promise<StepAttempt> {
    return rowToStepAttempt(row);
  }

  // oxlint-disable-next-line typescript/require-await -- chunk reads will await
  protected async toSchedule(row: Row): Promise<WorkflowSchedule> {
    return rowToWorkflowSchedule(row);
  }

  // ---- workflow runs ------------------------------------------------------

  /**
   * Build the field table of a new run.
   * @param id - Run id
   * @param params - Run parameters
   * @returns Fields for the insert script
   */
  protected async runFields(
    id: string,
    params: Readonly<CreateWorkflowRunParams>,
  ): Promise<Record<string, FieldValue>> {
    return {
      id,
      namespaceId: this.namespaceId,
      workflowName: params.workflowName,
      version: params.version ?? undefined,
      idempotencyKey: params.idempotencyKey ?? undefined,
      config: await this.encode("config", params.config),
      context: await this.encode("context", params.context),
      input: await this.encode("input", params.input),
      parentStepAttemptNamespaceId:
        params.parentStepAttemptNamespaceId ?? undefined,
      parentStepAttemptId: params.parentStepAttemptId ?? undefined,
      availableAt: toMs(params.availableAt),
      deadlineAt: toMs(params.deadlineAt),
    };
  }

  async createWorkflowRun(
    params: Readonly<CreateWorkflowRunParams>,
  ): Promise<WorkflowRun> {
    const row = asRow(
      await this.call("owCreateRun", {
        run: await this.runFields(randomUUID(), params),
        dedupe: true,
        idemPeriodMs: DEFAULT_RUN_IDEMPOTENCY_PERIOD_MS,
        idemCutoff: Date.now() - DEFAULT_RUN_IDEMPOTENCY_PERIOD_MS,
      }),
    );
    if (!row) throw new Error("Failed to create workflow run");
    return await this.toRun(row);
  }

  async getWorkflowRun(
    params: Readonly<GetWorkflowRunParams>,
  ): Promise<WorkflowRun | null> {
    const row = asRow(
      await this.call("owGetRun", { id: params.workflowRunId }),
    );
    return row ? await this.toRun(row) : null;
  }

  async listWorkflowRuns(
    params: Readonly<ListWorkflowRunsParams>,
  ): Promise<PaginatedResponse<WorkflowRun>> {
    const limit = params.limit ?? DEFAULT_PAGINATION_PAGE_SIZE;
    const cursor = decodeListCursor(params);
    let index = "runs:all";
    let status: string | undefined;
    if (params.workflowName) {
      index = `runs:wf:${params.workflowName}`;
      status = params.status;
    } else if (params.status) {
      index = `runs:status:${params.status}`;
    }
    const rows = asRows(
      await this.call("owListRuns", {
        index,
        status,
        // newest first; a `before` cursor walks the other way
        desc: !params.before,
        cursorScore: cursor ? String(cursor.createdAt.getTime()) : undefined,
        cursorId: cursor?.id,
        limit: limit + 1,
      }),
    );
    const runs = await Promise.all(rows.map((row) => this.toRun(row)));
    return buildPaginatedResponse(runs, limit, !!params.after, !!params.before);
  }

  async countWorkflowRuns(): Promise<WorkflowRunCounts> {
    // safety: the script replies with a count per status.
    const counts = (await this.call("owCountRuns", {})) as Record<
      string,
      number
    >;
    return toWorkflowRunCounts(
      Object.entries(counts).map(([status, count]) => ({ status, count })),
    );
  }

  rerunWorkflowRun(
    _params: Readonly<RerunWorkflowRunParams>,
  ): Promise<WorkflowRun> {
    return notImplemented();
  }

  async claimWorkflowRun(
    params: Readonly<ClaimWorkflowRunParams>,
  ): Promise<WorkflowRun | null> {
    return await this.claims.claim({
      workerId: params.workerId,
      leaseDurationMs: params.leaseDurationMs,
    });
  }

  /**
   * Claim up to one run per request with a single command.
   * @param requests - Worker slots asking for a run, all with one lease duration
   * @returns Claimed runs and when the next one becomes available
   */
  protected async claimMany(
    requests: ReadonlyArray<ClaimRequest>,
  ): Promise<ClaimManyResult> {
    // safety: owClaimRuns replies with this shape.
    const reply = (await this.call("owClaimRuns", {
      workerIds: requests.map((request) => request.workerId),
      leaseMs: requests[0]?.leaseDurationMs ?? 0,
    })) as { runs?: unknown; nextAvailableAt?: number };
    // cjson encodes an empty table as an object
    const claimed = Array.isArray(reply.runs)
      ? (reply.runs as Array<{ run: Row }>)
      : [];
    return {
      runs: await Promise.all(claimed.map(({ run }) => this.toRun(run))),
      nextAvailableAt: reply.nextAvailableAt ?? null,
    };
  }

  /**
   * Turn the reply of a worker-owned transition into a run.
   * @param reply - Script reply; null when the worker no longer owns the run
   * @param operation - What was attempted, for the error
   * @returns The updated run
   */
  private async ownedRun(
    reply: unknown,
    operation: string,
  ): Promise<WorkflowRun> {
    const row = asRow(reply);
    requireRow(row, operation);
    const run = await this.toRun(row);
    await this.wakeParentElsewhere(run);
    return run;
  }

  /**
   * A finished child whose parent lives in another namespace cannot be woken
   * by the child's own script (other hash slot), so do it as a second call.
   * @param run - Run that may just have finished
   */
  private async wakeParentElsewhere(run: Readonly<WorkflowRun>): Promise<void> {
    if (
      !isTerminalStatus(run.status) ||
      !run.parentStepAttemptId ||
      !run.parentStepAttemptNamespaceId ||
      run.parentStepAttemptNamespaceId === this.namespaceId
    ) {
      return;
    }
    const parentKeys = keys(this.keyPrefix, run.parentStepAttemptNamespaceId);
    await this.executor.run(
      "owWakeParent",
      [parentKeys.p],
      [
        JSON.stringify({
          stepAttemptId: run.parentStepAttemptId,
          childNamespaceId: run.namespaceId,
          childId: run.id,
        }),
      ],
    );
  }

  async extendWorkflowRunLease(
    params: Readonly<ExtendWorkflowRunLeaseParams>,
  ): Promise<WorkflowRun> {
    return await this.ownedRun(
      await this.call("owExtendLease", {
        id: params.workflowRunId,
        workerId: params.workerId,
        leaseMs: params.leaseDurationMs,
      }),
      "extend lease for workflow run",
    );
  }

  async sleepWorkflowRun(
    params: Readonly<SleepWorkflowRunParams>,
  ): Promise<WorkflowRun> {
    return await this.ownedRun(
      await this.call("owSleepRun", {
        id: params.workflowRunId,
        workerId: params.workerId,
        availableAt: toMs(params.availableAt),
      }),
      "sleep workflow run",
    );
  }

  async completeWorkflowRun(
    params: Readonly<CompleteWorkflowRunParams>,
  ): Promise<WorkflowRun> {
    return await this.ownedRun(
      await this.call("owCompleteRun", {
        id: params.workflowRunId,
        workerId: params.workerId,
        output: await this.encode("output", params.output),
      }),
      "mark workflow run completed",
    );
  }

  async failWorkflowRun(
    params: Readonly<FailWorkflowRunParams>,
  ): Promise<WorkflowRun> {
    let { attempts, deadlineAt } = params;
    // callers that predate these fields don't pass the run's state
    if (attempts === undefined || deadlineAt === undefined) {
      const run = await this.getWorkflowRun({
        workflowRunId: params.workflowRunId,
      });
      if (!run) throw new Error("Workflow run not found");
      attempts = run.attempts;
      deadlineAt = run.deadlineAt;
    }
    const update = computeFailedWorkflowRunUpdate(
      params.retryPolicy,
      attempts,
      deadlineAt,
      params.error,
      new Date(),
    );
    return await this.ownedRun(
      await this.call("owFailRun", {
        id: params.workflowRunId,
        workerId: params.workerId,
        status: update.status,
        availableAt: toMs(update.availableAt),
        finishedAt: toMs(update.finishedAt),
        error: this.encodeError(update.error),
      }),
      "mark workflow run failed",
    );
  }

  async rescheduleWorkflowRunAfterFailedStepAttempt(
    params: Readonly<RescheduleWorkflowRunAfterFailedStepAttemptParams>,
  ): Promise<WorkflowRun> {
    return await this.ownedRun(
      await this.call("owRescheduleRun", {
        id: params.workflowRunId,
        workerId: params.workerId,
        availableAt: toMs(params.availableAt),
        error: this.encodeError(params.error),
      }),
      "reschedule workflow run after failed step attempt",
    );
  }

  async cancelWorkflowRun(
    params: Readonly<CancelWorkflowRunParams>,
  ): Promise<WorkflowRun> {
    // safety: owCancelRun replies with this shape.
    const reply = (await this.call("owCancelRun", {
      id: params.workflowRunId,
    })) as { changed: boolean; run?: Row };
    const run = reply.run ? await this.toRun(reply.run) : null;
    if (!reply.changed) {
      return resolveCancelWorkflowRunConflict(params.workflowRunId, run);
    }
    requireRow(run, "cancel workflow run");
    await this.wakeParentElsewhere(run);
    return run;
  }

  // ---- step attempts ------------------------------------------------------

  createStepAttempt(
    _params: Readonly<CreateStepAttemptParams>,
  ): Promise<StepAttempt> {
    return notImplemented();
  }

  getStepAttempt(
    _params: Readonly<GetStepAttemptParams>,
  ): Promise<StepAttempt | null> {
    return notImplemented();
  }

  listStepAttempts(
    _params: Readonly<ListStepAttemptsParams>,
  ): Promise<PaginatedResponse<StepAttempt>> {
    return notImplemented();
  }

  completeStepAttempt(
    _params: Readonly<CompleteStepAttemptParams>,
  ): Promise<StepAttempt> {
    return notImplemented();
  }

  failStepAttempt(
    _params: Readonly<FailStepAttemptParams>,
  ): Promise<StepAttempt> {
    return notImplemented();
  }

  setStepAttemptChildWorkflowRun(
    _params: Readonly<SetStepAttemptChildWorkflowRunParams>,
  ): Promise<StepAttempt> {
    return notImplemented();
  }

  // ---- signals ------------------------------------------------------------

  sendSignal(_params: Readonly<SendSignalParams>): Promise<SendSignalResult> {
    return notImplemented();
  }

  getSignalDelivery(
    _params: Readonly<GetSignalDeliveryParams>,
  ): Promise<JsonValue | undefined> {
    return notImplemented();
  }

  // ---- schedules ----------------------------------------------------------

  upsertWorkflowSchedule(
    _params: Readonly<WorkflowScheduleDefinition>,
  ): Promise<WorkflowSchedule> {
    return notImplemented();
  }

  getWorkflowSchedule(
    _params: Readonly<WorkflowScheduleIdParams>,
  ): Promise<WorkflowSchedule | null> {
    return notImplemented();
  }

  listWorkflowSchedules(
    _params: Readonly<PaginationOptions>,
  ): Promise<PaginatedResponse<WorkflowSchedule>> {
    return notImplemented();
  }

  pauseWorkflowSchedule(
    _params: Readonly<WorkflowScheduleIdParams & { paused: boolean }>,
  ): Promise<WorkflowSchedule> {
    return notImplemented();
  }

  deleteWorkflowSchedule(
    _params: Readonly<WorkflowScheduleIdParams>,
  ): Promise<void> {
    return notImplemented();
  }

  enqueueScheduledRuns(
    _params: Readonly<EnqueueScheduledRunsParams>,
  ): Promise<number> {
    return notImplemented();
  }

  // ---- lifecycle ----------------------------------------------------------

  async stop(): Promise<void> {
    await this.executor.close();
  }
}

function notImplemented(): Promise<never> {
  return Promise.reject(new Error("not implemented"));
}

/**
 * Epoch milliseconds of a date, as scripts take them.
 * @param value - Date, or null
 * @returns Milliseconds as a string, or undefined for null
 */
export function toMs(
  value: Readonly<Date> | null | undefined,
): string | undefined {
  return value ? String(value.getTime()) : undefined;
}
