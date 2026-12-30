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
import type { RedisCommand, RedisExecutor } from "./executor.js";
import { keys } from "./keys.js";
import type { Keys } from "./keys.js";
import { RunPriority, RunRules } from "./options.js";
import type { ResolvedRunRules, RunRulesOptions } from "./options.js";
import {
  byteLength,
  CHUNK_MARKER_PREFIX,
  encodeError,
  encodePayload,
  joinParts,
  PayloadTooLargeError,
  REPLAY_MARKER,
  splitIntoParts,
  wireLength,
} from "./payload.js";
import type { OversizedPolicy } from "./payload.js";
import { normalizeKeep } from "./retention.js";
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
export interface BackendOptions extends RunRulesOptions {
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

/**
 * A payload field as scripts take it: JSON text, chunk parts staged under an
 * upload id, or absent for null.
 */
type FieldValue = string | { upload: string; count: number } | undefined;

/** Staged chunk parts that no record claimed expire after this long. */
const STAGE_TTL_SECONDS = 3600;

const DEFAULT_MAX_PAYLOAD_BYTES = 1_048_576;

/** Room for a truncated error and for one chunk part. */
const MIN_MAX_PAYLOAD_BYTES = 64;

/** Hash fields that hold a payload, and so can hold a chunk or replay marker. */
const PAYLOAD_FIELDS: ReadonlySet<string> = new Set([
  "config",
  "context",
  "data",
  "input",
  "output",
]);

/** The Redis backend, independent of transport. */
export class BackendCore implements Backend {
  protected readonly executor: RedisExecutor;
  protected readonly namespaceId: string;
  protected readonly keys: Keys;
  protected readonly maxPayloadBytes: number;
  protected readonly oversizedPayload: OversizedPolicy;
  protected readonly keyPrefix: string;
  protected readonly claims: ClaimBatcher;
  /** Retention and aging options as scripts take them (ARGV[2]). */
  protected readonly retention: string;
  /** Priority and idempotency settings per workflow. */
  protected readonly rules: RunRules;

  /**
   * @param executor - Transport
   * @param options - Backend options
   * @param transport - Options only some transports support
   * @param transport.claimWaitMs - Longest an empty claim waits for work
   */
  constructor(
    executor: RedisExecutor,
    options: BackendOptions,
    transport: { claimWaitMs?: number } = {},
  ) {
    this.executor = executor;
    this.namespaceId = options.namespaceId ?? DEFAULT_NAMESPACE_ID;
    this.keyPrefix = options.keyPrefix ?? "ow";
    this.keys = keys(this.keyPrefix, this.namespaceId);
    // nulls are dropped: cjson would decode them as a truthy sentinel
    this.rules = new RunRules(options);
    this.retention = JSON.stringify(
      {
        complete: normalizeKeep(options.removeOnComplete),
        fail: normalizeKeep(options.removeOnFail),
        aging: this.rules.aging,
      },
      (_key, value: unknown) => value ?? undefined,
    );
    const claimWaitMs = transport.claimWaitMs ?? 0;
    if (!Number.isFinite(claimWaitMs) || claimWaitMs < 0) {
      throw new RangeError("claimWaitMs must be a non-negative number");
    }
    const listen = executor.listenForWake?.bind(executor);
    this.claims = new ClaimBatcher(
      (requests) => this.claimMany(requests),
      listen && claimWaitMs > 0
        ? {
            waitMs: claimWaitMs,
            listen: (readyTimeoutMs) => listen(this.keys.wake, readyTimeoutMs),
          }
        : undefined,
    );
    this.maxPayloadBytes = options.maxPayloadBytes ?? DEFAULT_MAX_PAYLOAD_BYTES;
    if (
      !Number.isInteger(this.maxPayloadBytes) ||
      this.maxPayloadBytes < MIN_MAX_PAYLOAD_BYTES
    ) {
      throw new RangeError(
        `maxPayloadBytes must be an integer of at least ${String(MIN_MAX_PAYLOAD_BYTES)}`,
      );
    }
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
    return await this.executor.run(
      name,
      [this.keys.p],
      // The id is part of the command, so a copy the client sends again
      // after losing the reply carries the same one.
      [JSON.stringify({ ...args, opId: randomUUID() }), this.retention],
    );
  }

  /**
   * Encode payload fields for one request, applying the size policy.
   *
   * With the chunk policy no request carries more than `maxPayloadBytes` of
   * payload: oversized fields are split, and when several smaller fields
   * together exceed the limit the largest are staged too. Parts are uploaded
   * one request each under a staging key; the script that writes the record
   * moves them into place and fails if any is missing.
   * @param values - Payloads by field name; null and undefined are omitted
   * @param replayField - Field the replay policy applies to, if any
   * @returns Field values for the script, and whether `replayField` is replayed
   */
  protected async encodeFields<Field extends string>(
    values: Readonly<Record<Field, JsonValue | null | undefined>>,
    replayField?: Field,
  ): Promise<{ fields: Record<Field, FieldValue>; replay: boolean }> {
    // safety: every field is assigned below or stays undefined.
    const fields = {} as Record<Field, FieldValue>;
    const inline: Array<{ field: Field; json: string; size: number }> = [];
    const chunked: Array<{ field: Field; parts: Array<string> }> = [];
    let replay = false;

    // safety: Object.entries returns the record's own field names.
    const entries = Object.entries(values) as Array<
      [Field, JsonValue | null | undefined]
    >;
    for (const [field, value] of entries) {
      if (value === null || value === undefined) continue;
      const encoded = encodePayload(field, value, {
        maxPayloadBytes: this.maxPayloadBytes,
        policy: this.oversizedPayload,
        replayAllowed: field === replayField,
      });
      if (encoded.kind === "inline") {
        // inline values travel JSON-escaped inside the script argument, and
        // a REST request escapes that argument once more
        const size = wireLength(encoded.value);
        inline.push({ field, json: encoded.value, size });
      } else if (encoded.kind === "chunks") {
        chunked.push({ field, parts: encoded.parts });
      } else {
        replay = true;
      }
    }

    if (this.oversizedPayload === "chunk") {
      inline.sort((a, b) => a.size - b.size);
      let total = inline.reduce((sum, entry) => sum + entry.size, 0);
      while (total > this.maxPayloadBytes) {
        const largest = inline.pop();
        if (!largest) break;
        total -= largest.size;
        chunked.push({
          field: largest.field,
          parts: splitIntoParts(largest.json, this.maxPayloadBytes),
        });
      }
    }

    for (const entry of inline) fields[entry.field] = entry.json;
    for (const entry of chunked) {
      const upload = randomUUID();
      const stage = this.keys.stage(upload);
      for (const [index, part] of entry.parts.entries()) {
        // by index, so a part the client sends twice is stored once
        await this.executor.batch([
          ["HSET", stage, index, part],
          ["EXPIRE", stage, STAGE_TTL_SECONDS],
        ]);
      }
      fields[entry.field] = { upload, count: entry.parts.length };
    }
    return { fields, replay };
  }

  /**
   * Encode one payload field.
   * @param field - Field name
   * @param value - Payload
   * @returns Field value for the script; undefined for null
   */
  protected async encode(
    field: string,
    value: JsonValue | null | undefined,
  ): Promise<FieldValue> {
    const { fields } = await this.encodeFields({ [field]: value });
    return fields[field];
  }

  /**
   * Resolve the stored form of a record's payload fields: fetch chunked
   * fields one part per request, and drop outputs that were not stored.
   * @param recordKey - Key of the record hash
   * @param row - Record hash as a script returned it
   * @returns The row with JSON text in every payload field
   */
  protected async hydrate(
    recordKey: string,
    row: Row,
    missing: "throw" | "null" = "throw",
  ): Promise<Row> {
    let resolved = row;
    for (const [field, value] of Object.entries(row)) {
      // names, keys and ids can hold any text, including a marker's
      if (!PAYLOAD_FIELDS.has(field)) continue;
      if (value === REPLAY_MARKER) {
        const { [field]: _dropped, ...rest } = resolved;
        resolved = rest;
      } else if (value.startsWith(CHUNK_MARKER_PREFIX)) {
        const text = await this.readChunks(recordKey, field, value, missing);
        if (text === null) {
          const { [field]: _gone, ...rest } = resolved;
          resolved = rest;
        } else {
          resolved = { ...resolved, [field]: text };
        }
      }
    }
    return resolved;
  }

  /**
   * Fetch a chunked field, one part per request. The parts of a field can be
   * replaced between two requests (a pending run's input, by a create with
   * its idempotency key), so the upload the parts belong to is read with the
   * first and the last part: if it changed, or a part is gone, the field is
   * read again from the record.
   * @param recordKey - Key of the record hash
   * @param field - Payload field
   * @param marker - The field's value in the record: a chunk marker
   * @param missing - What to do when the record was removed meanwhile
   * @returns JSON text, or null when the value is gone
   */
  private async readChunks(
    recordKey: string,
    field: string,
    marker: string,
    missing: "throw" | "null",
  ): Promise<string | null> {
    const chunkKey = this.keys.chunk(recordKey, field);
    let current = marker;
    for (let attempt = 0; attempt <= CHUNK_READ_RETRIES; attempt++) {
      // replaced by a value small enough to be stored inline
      if (!current.startsWith(CHUNK_MARKER_PREFIX)) {
        return current === REPLAY_MARKER ? null : current;
      }
      const count = Number(current.slice(CHUNK_MARKER_PREFIX.length));
      const parts: Array<string> = [];
      let first: unknown = null;
      let last: unknown = null;
      for (let index = 0; index < count; index++) {
        const commands: Array<RedisCommand> = [["HGET", chunkKey, index]];
        if (index === 0 || index === count - 1) {
          commands.push(["HGET", chunkKey, "id"]);
        }
        const [part, upload] = await this.executor.batch(commands);
        if (index === 0) first = upload ?? null;
        if (index === count - 1) last = upload ?? null;
        if (typeof part !== "string") break;
        parts.push(part);
      }
      if (parts.length === count && first === last) return joinParts(parts);
      const [stored] = await this.executor.batch([["HGET", recordKey, field]]);
      // the record was removed while it was being read
      if (typeof stored !== "string") break;
      current = stored;
    }
    if (missing === "throw") {
      throw new TypeError(
        `A chunk of "${field}" is missing; the record was removed or kept changing while it was being read`,
      );
    }
    return null;
  }

  /**
   * Encode an error; errors over the limit are truncated, never rejected.
   * @param error - Serialized error
   * @returns JSON text within the limit
   */
  protected encodeError(error: Readonly<SerializedError>): string {
    return encodeError(error, this.maxPayloadBytes);
  }

  protected async toRun(
    row: Row,
    missing: "throw" | "null" = "throw",
  ): Promise<WorkflowRun> {
    return rowToWorkflowRun(
      await this.hydrate(this.keys.run(row["id"] ?? ""), row, missing),
    );
  }

  protected async toStep(row: Row): Promise<StepAttempt> {
    return rowToStepAttempt(
      await this.hydrate(this.keys.step(row["id"] ?? ""), row),
    );
  }

  protected async toSchedule(row: Row): Promise<WorkflowSchedule> {
    return rowToWorkflowSchedule(
      await this.hydrate(this.keys.sched(row["id"] ?? ""), row),
    );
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
    const { fields } = await this.encodeFields({
      config: params.config,
      context: params.context,
      input: params.input,
    });
    return {
      id,
      namespaceId: this.namespaceId,
      workflowName: params.workflowName,
      version: params.version ?? undefined,
      idempotencyKey: params.idempotencyKey ?? undefined,
      ...fields,
      parentStepAttemptNamespaceId:
        params.parentStepAttemptNamespaceId ?? undefined,
      parentStepAttemptId: params.parentStepAttemptId ?? undefined,
      availableAt: toMs(params.availableAt),
      deadlineAt: toMs(params.deadlineAt),
      ...this.priorityFields(params.workflowName),
    };
  }

  /**
   * The priority fields of a new run. A Normal run stores none, like a run
   * created before priorities existed.
   * @param workflowName - Workflow name
   * @returns Fields for the insert script
   */
  private priorityFields(workflowName: string): {
    priority?: string;
    maxAgeMs?: string;
  } {
    const { priority, maxAgeMs } = this.rules.for(workflowName);
    return {
      ...(priority === RunPriority.Normal
        ? {}
        : { priority: String(priority) }),
      ...(maxAgeMs === undefined ? {} : { maxAgeMs: String(maxAgeMs) }),
    };
  }

  async createWorkflowRun(
    params: Readonly<CreateWorkflowRunParams>,
  ): Promise<WorkflowRun> {
    const row = asRow(
      await this.call("owCreateRun", {
        run: await this.runFields(randomUUID(), params),
        idem: this.idempotencyFor(params),
      }),
    );
    if (!row) throw new Error("Failed to create workflow run");
    return await this.toRun(row);
  }

  /**
   * The idempotency rules of a create. OpenWorkflow finds a child run again
   * through its key, so a run created by a parent step always gets the
   * existing run back, whatever its workflow is configured to do.
   * @param params - Run parameters
   * @returns Rules for the insert script
   */
  private idempotencyFor(
    params: Readonly<CreateWorkflowRunParams>,
  ):
    | NonNullable<ResolvedRunRules["idem"]>
    | Omit<NonNullable<ResolvedRunRules["idem"]>, "ttlMs">
    | { legacy: true; periodMs: number; cutoff: number } {
    const { idem } = this.rules.for(params.workflowName);
    if (!idem) {
      // no idempotency option applies: as OpenWorkflow's other backends do,
      // a key holds for a day from the run's creation, on this clock
      return {
        legacy: true,
        periodMs: DEFAULT_RUN_IDEMPOTENCY_PERIOD_MS,
        cutoff: Date.now() - DEFAULT_RUN_IDEMPOTENCY_PERIOD_MS,
      };
    }
    // a child's key holds for as long as the child exists, so a parent step
    // that retries late still finds it: no ttl of its own
    return params.parentStepAttemptId === null
      ? idem
      : { scope: "all", strategy: "returnExisting" };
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
              // names, indexes and statuses only: payloads are not needed
              slim: true,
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
    })) as { runs?: unknown; nextAvailableAt?: number; now: number };
    // cjson encodes an empty table as an object
    const claimed = Array.isArray(reply.runs)
      ? (reply.runs as Array<{ run: Row }>)
      : [];
    // one unreadable run must not strand the others claimed with it
    const hydrated = await Promise.allSettled(
      claimed.map(({ run }) => this.toRun(run)),
    );
    const runs = hydrated.flatMap((result) =>
      result.status === "fulfilled" ? [result.value] : [],
    );
    const failure = hydrated.find((result) => result.status === "rejected");
    if (failure && runs.length === 0) throw failure.reason;
    return {
      runs,
      nextAvailableAt: reply.nextAvailableAt ?? null,
      now: reply.now,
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
    // retention may have removed the run, and its chunks, in the same script
    // that finished it; chunked fields then read as null
    const run = await this.toRun(row, "null");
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
    const run = await this.ownedRun(
      await this.call("owCompleteRun", {
        id: params.workflowRunId,
        workerId: params.workerId,
        output: await this.encode("output", params.output),
      }),
      "mark workflow run completed",
    );
    // the stored output is what the caller passed, so there is no need to
    // depend on reading it back (it may already be removed by retention)
    return { ...run, output: params.output };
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
    const run = reply.run ? await this.toRun(reply.run, "null") : null;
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
    const payloads = await this.encodeFields({
      config: params.config,
      // safety: step attempt contexts are plain JSON objects.
      context: context as JsonValue | null,
    });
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
          ...payloads.fields,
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
    const { fields, replay } = await this.encodeFields(
      { output: params.output },
      "output",
    );
    const row = asRow(
      await this.call("owCompleteStep", {
        runId: params.workflowRunId,
        stepId: params.stepAttemptId,
        workerId: params.workerId,
        output: fields.output,
        replay: replay || undefined,
      }),
    );
    if (row?.["refused"] === "replay") {
      // only function steps can be replayed; a signal, sleep or child
      // workflow result cannot be recomputed
      throw new PayloadTooLargeError(
        "output",
        byteLength(JSON.stringify(params.output)),
        this.maxPayloadBytes,
      );
    }
    requireRow(row, "mark step attempt completed");
    const step = await this.toStep(row);
    // The output was not stored, but this execution still gets it; the step
    // runs again when the workflow is next resumed. An attempt that was
    // already completed keeps the output stored for it.
    return row["output"] === REPLAY_MARKER
      ? { ...step, output: params.output }
      : step;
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
    const data = await this.encode("data", params.data);
    const reply = (await this.call("owSendSignal", {
      signal: params.signal,
      // chunked data is staged once and copied to each delivery
      data: typeof data === "string" ? data : undefined,
      dataUpload: typeof data === "object" ? data : undefined,
      idempotencyKey: params.idempotencyKey ?? undefined,
      idemPeriodMs: DEFAULT_RUN_IDEMPOTENCY_PERIOD_MS,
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
    const { data } = await this.hydrate(
      this.keys.signalDelivery(params.stepAttemptId),
      row,
    );
    // safety: the data field holds JSON text written by sendSignal.
    return data === undefined ? null : (JSON.parse(data) as JsonValue);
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
    // The next run time is computed here, from the definition as read. The
    // script refuses it if the definition changed in between; read again.
    for (let attempt = 0; attempt < SCHEDULE_RETRIES; attempt++) {
      const schedule = await this.getWorkflowSchedule(params);
      requireRow(schedule, "change schedule pause state");
      const wasPaused = schedule.nextRunAt === null;
      if (wasPaused === params.paused) return schedule;
      const next = params.paused
        ? null
        : nextScheduleOccurrence(schedule, new Date());
      const reply = await this.call("owSetScheduleNext", {
        id: params.workflowScheduleId,
        wasPaused,
        cron: schedule.cron,
        timezone: schedule.timezone,
        nextRunAt: toMs(next),
      });
      // safety: the script replies with a schedule hash or { conflict }.
      if ((reply as { conflict?: unknown } | null)?.conflict === true) continue;
      const row = asRow(reply);
      requireRow(row, "change schedule pause state");
      return await this.toSchedule(row);
    }
    throw new Error(
      `Workflow schedule ${params.workflowScheduleId} kept changing while its pause state was being changed`,
    );
  }

  async deleteWorkflowSchedule(
    params: Readonly<WorkflowScheduleIdParams>,
  ): Promise<void> {
    await this.call("owDeleteSchedule", { id: params.workflowScheduleId });
  }

  async enqueueScheduledRuns(
    params: Readonly<EnqueueScheduledRunsParams>,
  ): Promise<number> {
    const before = toMs(params.before) ?? "";
    const due = asRows(
      await this.call("owDueSchedules", { before, limit: params.limit }),
    );
    if (due.length === 0) return 0;
    // the next occurrence needs the cron parser, so it is computed here; the
    // script skips any schedule another dispatcher advanced in the meantime
    const items = due.map((row) => ({
      id: row["id"],
      expectNext: row["nextRunAt"],
      cron: row["cron"],
      timezone: row["timezone"],
      workflowName: row["workflowName"],
      next: toMs(
        nextScheduleOccurrence(
          { cron: row["cron"] ?? "", timezone: row["timezone"] ?? "" },
          params.before,
        ),
      ),
      runId: randomUUID(),
      priority: this.priorityFields(row["workflowName"] ?? "").priority,
      maxAgeMs: this.priorityFields(row["workflowName"] ?? "").maxAgeMs,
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
    this.claims.stop();
    await this.executor.close();
  }
}

/** How often a chunked field is read again when it is replaced meanwhile. */
const CHUNK_READ_RETRIES = 5;

/** How often a schedule change is retried when it is modified concurrently. */
const SCHEDULE_RETRIES = 5;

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
 * @throws {RangeError} When the date is invalid
 */
export function toMs(
  value: Readonly<Date> | null | undefined,
): string | undefined {
  if (!value) return undefined;
  const time = value.getTime();
  // scripts are not rolled back: a bad timestamp must never reach one
  if (!Number.isFinite(time)) throw new RangeError("Invalid date");
  return String(time);
}
