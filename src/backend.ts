import { randomUUID } from "node:crypto";

import {
  buildPaginatedResponse,
  computeFailedWorkflowRunUpdate,
  decodeListCursor,
  DEFAULT_NAMESPACE_ID,
  DEFAULT_PAGINATION_PAGE_SIZE,
  DEFAULT_RUN_IDEMPOTENCY_PERIOD_MS,
  isTerminalStatus,
  nextScheduleOccurrence,
  prepareWorkflowRerun,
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

  protected async toRun(row: Row): Promise<WorkflowRun> {
    return rowToWorkflowRun(row);
  }

  protected async toStep(row: Row): Promise<StepAttempt> {
    return rowToStepAttempt(row);
  }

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

  async rerunWorkflowRun(
    request: Readonly<RerunWorkflowRunParams>,
  ): Promise<WorkflowRun> {
    const source = await this.getWorkflowRun({
      workflowRunId: request.workflowRunId,
    });
    const steps =
      request.fromStep === null
        ? []
        : asRows(
            await this.call("owListSteps", {
              runId: request.workflowRunId,
              desc: false,
              limit: MAX_RERUN_STEPS,
            }),
          ).map((row) => rowToStepAttempt(stripPayloads(row)));
    const { params, stepIndex } = prepareWorkflowRerun(source, request, steps);
    const row = asRow(
      await this.call("owRerun", {
        run: await this.runFields(randomUUID(), params),
        sourceId: request.workflowRunId,
        stepIndex: stepIndex ?? undefined,
        newIds: stepIndex === null ? [] : steps.map(() => randomUUID()),
      }),
    );
    requireRow(row, "create workflow run");
    return await this.toRun(row);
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

  async createStepAttempt(
    params: Readonly<CreateStepAttemptParams>,
  ): Promise<StepAttempt> {
    const { context } = params;
    const row = asRow(
      await this.call("owCreateStep", {
        runId: params.workflowRunId,
        workerId: params.workerId,
        step: {
          id: randomUUID(),
          namespaceId: this.namespaceId,
          stepName: params.stepName,
          stepIndex:
            params.stepIndex === null || params.stepIndex === undefined
              ? undefined
              : String(params.stepIndex),
          kind: params.kind,
          config: await this.encode("config", params.config),
          // safety: step attempt contexts are plain JSON objects.
          context: await this.encode("context", context as JsonValue | null),
        },
        // indexes the attempt so sendSignal can find it
        signal: context?.kind === "signal-wait" ? context.signal : undefined,
      }),
    );
    requireRow(row, "create step attempt");
    return await this.toStep(row);
  }

  async getStepAttempt(
    params: Readonly<GetStepAttemptParams>,
  ): Promise<StepAttempt | null> {
    const row = asRow(
      await this.call("owGetStep", { id: params.stepAttemptId }),
    );
    return row ? await this.toStep(row) : null;
  }

  async listStepAttempts(
    params: Readonly<ListStepAttemptsParams>,
  ): Promise<PaginatedResponse<StepAttempt>> {
    const limit = params.limit ?? DEFAULT_PAGINATION_PAGE_SIZE;
    const cursor = decodeListCursor(params);
    const rows = asRows(
      await this.call("owListSteps", {
        runId: params.workflowRunId,
        // oldest first; a `before` cursor walks the other way
        desc: !!params.before,
        cursorScore: cursor ? String(cursor.createdAt.getTime()) : undefined,
        cursorMember: cursor
          ? stepMember(cursor.stepIndex ?? null, cursor.id)
          : undefined,
        limit: limit + 1,
      }),
    );
    const steps = await Promise.all(rows.map((row) => this.toStep(row)));
    return buildPaginatedResponse(
      steps,
      limit,
      !!params.after,
      !!params.before,
    );
  }

  async completeStepAttempt(
    params: Readonly<CompleteStepAttemptParams>,
  ): Promise<StepAttempt> {
    const row = asRow(
      await this.call("owCompleteStep", {
        runId: params.workflowRunId,
        stepId: params.stepAttemptId,
        workerId: params.workerId,
        output: await this.encode("output", params.output),
      }),
    );
    requireRow(row, "mark step attempt completed");
    return await this.toStep(row);
  }

  async failStepAttempt(
    params: Readonly<FailStepAttemptParams>,
  ): Promise<StepAttempt> {
    const row = asRow(
      await this.call("owFailStep", {
        runId: params.workflowRunId,
        stepId: params.stepAttemptId,
        workerId: params.workerId,
        error: this.encodeError(params.error),
      }),
    );
    requireRow(row, "mark step attempt failed");
    return await this.toStep(row);
  }

  async setStepAttemptChildWorkflowRun(
    params: Readonly<SetStepAttemptChildWorkflowRunParams>,
  ): Promise<StepAttempt> {
    const row = asRow(
      await this.call("owSetStepChild", {
        runId: params.workflowRunId,
        stepId: params.stepAttemptId,
        workerId: params.workerId,
        childNamespaceId: params.childWorkflowRunNamespaceId,
        childId: params.childWorkflowRunId,
      }),
    );
    requireRow(row, "set step attempt child workflow run");
    return await this.toStep(row);
  }

  // ---- signals ------------------------------------------------------------

  async sendSignal(
    params: Readonly<SendSignalParams>,
  ): Promise<SendSignalResult> {
    // safety: owSendSignal replies with this shape.
    const reply = (await this.call("owSendSignal", {
      signal: params.signal,
      data: await this.encode("data", params.data),
      idempotencyKey: params.idempotencyKey ?? undefined,
    })) as { workflowRunIds?: unknown };
    // cjson encodes an empty table as an object
    return {
      workflowRunIds: Array.isArray(reply.workflowRunIds)
        ? (reply.workflowRunIds as Array<string>)
        : [],
    };
  }

  async getSignalDelivery(
    params: Readonly<GetSignalDeliveryParams>,
  ): Promise<JsonValue | undefined> {
    const row = asRow(
      await this.call("owGetSignalDelivery", { stepId: params.stepAttemptId }),
    );
    if (!row) return undefined;
    return row["data"] === undefined
      ? null
      : // safety: the data field holds JSON text written by sendSignal.
        (JSON.parse(row["data"]) as JsonValue);
  }

  // ---- schedules ----------------------------------------------------------

  async upsertWorkflowSchedule(
    params: Readonly<WorkflowScheduleDefinition>,
  ): Promise<WorkflowSchedule> {
    const row = asRow(
      await this.call("owUpsertSchedule", {
        schedule: {
          id: params.id,
          namespaceId: this.namespaceId,
          workflowName: params.workflowName,
          input: await this.encode("input", params.input),
          cron: params.cron,
          timezone: params.timezone,
        },
        nextRunAt: toMs(nextScheduleOccurrence(params, new Date())),
      }),
    );
    requireRow(row, "register schedule");
    return await this.toSchedule(row);
  }

  async getWorkflowSchedule(
    params: Readonly<WorkflowScheduleIdParams>,
  ): Promise<WorkflowSchedule | null> {
    const row = asRow(
      await this.call("owGetSchedule", { id: params.workflowScheduleId }),
    );
    return row ? await this.toSchedule(row) : null;
  }

  async listWorkflowSchedules(
    params: Readonly<PaginationOptions>,
  ): Promise<PaginatedResponse<WorkflowSchedule>> {
    const limit = params.limit ?? DEFAULT_PAGINATION_PAGE_SIZE;
    const cursor = decodeListCursor(params);
    const rows = asRows(
      await this.call("owListSchedules", {
        desc: !!params.before,
        cursorScore: cursor ? String(cursor.createdAt.getTime()) : undefined,
        cursorId: cursor?.id,
        limit: limit + 1,
      }),
    );
    const schedules = await Promise.all(
      rows.map((row) => this.toSchedule(row)),
    );
    return buildPaginatedResponse(
      schedules,
      limit,
      !!params.after,
      !!params.before,
    );
  }

  async pauseWorkflowSchedule(
    params: Readonly<WorkflowScheduleIdParams & { paused: boolean }>,
  ): Promise<WorkflowSchedule> {
    const schedule = await this.getWorkflowSchedule(params);
    requireRow(schedule, "change schedule pause state");
    const wasPaused = schedule.nextRunAt === null;
    if (wasPaused === params.paused) return schedule;
    const next = params.paused
      ? null
      : nextScheduleOccurrence(schedule, new Date());
    const row = asRow(
      await this.call("owSetScheduleNext", {
        id: params.workflowScheduleId,
        wasPaused,
        nextRunAt: toMs(next),
      }),
    );
    requireRow(row, "change schedule pause state");
    return await this.toSchedule(row);
  }

  async deleteWorkflowSchedule(
    params: Readonly<WorkflowScheduleIdParams>,
  ): Promise<void> {
    await this.call("owDeleteSchedule", { id: params.workflowScheduleId });
  }

  async enqueueScheduledRuns(
    params: Readonly<EnqueueScheduledRunsParams>,
  ): Promise<number> {
    const before = String(params.before.getTime());
    const due = asRows(
      await this.call("owDueSchedules", { before, limit: params.limit }),
    );
    if (due.length === 0) return 0;
    // the next occurrence needs the cron parser, so it is computed here; the
    // script skips any schedule another dispatcher advanced in the meantime
    const items = due.map((row) => ({
      id: row["id"],
      expectNext: row["nextRunAt"],
      next: toMs(
        nextScheduleOccurrence(
          { cron: row["cron"] ?? "", timezone: row["timezone"] ?? "" },
          params.before,
        ),
      ),
      runId: randomUUID(),
    }));
    const count = await this.call("owEnqueueScheduled", {
      before,
      namespaceId: this.namespaceId,
      items,
    });
    return Number(count);
  }

  // ---- lifecycle ----------------------------------------------------------

  async stop(): Promise<void> {
    await this.executor.close();
  }
}

/** Upper bound on the steps of a run read for a rerun. */
const MAX_RERUN_STEPS = 100_000;

/**
 * Sorted-set member of a step attempt, as the Lua step_member builds it.
 * @param stepIndex - Step index, or null
 * @param id - Step attempt id
 * @returns Member that orders by step index, then id
 */
function stepMember(stepIndex: number | null, id: string): string {
  const order = stepIndex === null ? 0 : stepIndex + 1;
  return `${String(order).padStart(10, "0")}:${id}`;
}

/**
 * Drop the payload fields of a step row, for callers that only need its
 * name, order and status.
 * @param row - Step attempt hash
 * @returns The row without output, error and context
 */
function stripPayloads(row: Row): Row {
  const { output: _output, error: _error, context: _context, ...rest } = row;
  return { ...rest, config: "{}" };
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
