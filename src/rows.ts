import type {
  JsonValue,
  SerializedError,
  StepAttempt,
  WorkflowRun,
  WorkflowSchedule,
} from "openworkflow/backend";

/** A record hash as scripts return it: every value is a string. */
export type Row = Record<string, string>;

/**
 * Narrow a script reply to a record hash.
 * @param reply - Parsed script reply
 * @returns The row, or null when the reply is not an object
 */
export function asRow(reply: unknown): Row | null {
  if (reply === null || typeof reply !== "object" || Array.isArray(reply)) {
    return null;
  }
  // safety: scripts reply with cjson-encoded hashes of string values.
  return reply as Row;
}

/**
 * Narrow a list reply (`{ rows: [...] }`) to its rows. cjson encodes an empty
 * Lua table as an object, so anything but an array means no rows.
 * @param reply - Parsed script reply
 * @returns Rows
 */
export function asRows(reply: unknown): Array<Row> {
  const rows = (reply as { rows?: unknown } | null)?.rows;
  // safety: scripts reply with arrays of cjson-encoded hashes.
  return Array.isArray(rows) ? (rows as Array<Row>) : [];
}

function date(value: string | undefined): Date | null {
  return value === undefined ? null : new Date(Number(value));
}

function requiredDate(value: string | undefined, field: string): Date {
  if (value === undefined) throw new Error(`${field} is required`);
  return new Date(Number(value));
}

function json(value: string | undefined): JsonValue | null {
  if (value === undefined) return null;
  // safety: payload fields hold JSON text written by this backend.
  return JSON.parse(value) as JsonValue | null;
}

function requiredJson(value: string | undefined, field: string): JsonValue {
  const parsed = json(value);
  if (parsed === null) throw new Error(`${field} is required`);
  return parsed;
}

/**
 * Convert a run hash to a WorkflowRun.
 * @param row - Run hash with chunked fields already resolved
 * @returns Workflow run
 */
export function rowToWorkflowRun(row: Row): WorkflowRun {
  return {
    namespaceId: row["namespaceId"] ?? "",
    id: row["id"] ?? "",
    workflowName: row["workflowName"] ?? "",
    workflowScheduleId: row["workflowScheduleId"] ?? null,
    version: row["version"] ?? null,
    // safety: scripts only write domain status values.
    status: row["status"] as WorkflowRun["status"],
    idempotencyKey: row["idempotencyKey"] ?? null,
    config: requiredJson(row["config"], "config"),
    context: json(row["context"]),
    input: json(row["input"]),
    output: json(row["output"]),
    // safety: the error field holds a serialized error.
    error: json(row["error"]) as SerializedError | null,
    attempts: Number(row["attempts"] ?? 0),
    parentStepAttemptNamespaceId: row["parentStepAttemptNamespaceId"] ?? null,
    parentStepAttemptId: row["parentStepAttemptId"] ?? null,
    workerId: row["workerId"] ?? null,
    availableAt: date(row["availableAt"]),
    deadlineAt: date(row["deadlineAt"]),
    startedAt: date(row["startedAt"]),
    finishedAt: date(row["finishedAt"]),
    createdAt: requiredDate(row["createdAt"], "createdAt"),
    updatedAt: requiredDate(row["updatedAt"], "updatedAt"),
  };
}

/**
 * Convert a step attempt hash to a StepAttempt.
 * @param row - Step attempt hash with chunked fields already resolved
 * @returns Step attempt
 */
export function rowToStepAttempt(row: Row): StepAttempt {
  const stepIndex = row["stepIndex"];
  return {
    namespaceId: row["namespaceId"] ?? "",
    id: row["id"] ?? "",
    workflowRunId: row["workflowRunId"] ?? "",
    stepName: row["stepName"] ?? "",
    stepIndex: stepIndex === undefined ? null : Number(stepIndex),
    // safety: scripts only write domain kind and status values.
    kind: row["kind"] as StepAttempt["kind"],
    status: row["status"] as StepAttempt["status"],
    config: requiredJson(row["config"], "config"),
    // safety: the context field holds a step attempt context.
    context: json(row["context"]) as StepAttempt["context"],
    output: json(row["output"]),
    error: json(row["error"]),
    childWorkflowRunNamespaceId: row["childWorkflowRunNamespaceId"] ?? null,
    childWorkflowRunId: row["childWorkflowRunId"] ?? null,
    startedAt: date(row["startedAt"]),
    finishedAt: date(row["finishedAt"]),
    createdAt: requiredDate(row["createdAt"], "createdAt"),
    updatedAt: requiredDate(row["updatedAt"], "updatedAt"),
  };
}

/**
 * Convert a schedule hash to a WorkflowSchedule.
 * @param row - Schedule hash with chunked fields already resolved
 * @returns Schedule
 */
export function rowToWorkflowSchedule(row: Row): WorkflowSchedule {
  return {
    namespaceId: row["namespaceId"] ?? "",
    id: row["id"] ?? "",
    workflowName: row["workflowName"] ?? "",
    input: json(row["input"]),
    cron: row["cron"] ?? "",
    timezone: row["timezone"] ?? "",
    nextRunAt: date(row["nextRunAt"]),
    createdAt: requiredDate(row["createdAt"], "createdAt"),
    updatedAt: requiredDate(row["updatedAt"], "updatedAt"),
  };
}
