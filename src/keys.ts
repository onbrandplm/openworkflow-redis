/** Key names of one namespace. Every key shares the hash tag `{prefix:namespace}`. */
export interface Keys {
  /** The hash tag itself; scripts build their keys from it. */
  readonly p: string;
  run(id: string): string;
  /** Key of the hash holding a record field's chunk parts, by index. */
  chunk: (recordKey: string, field: string) => string;
  runChunk(id: string, field: string): string;
  readonly runsAll: string;
  runsStatus(status: string): string;
  runsWorkflow(workflowName: string): string;
  readonly claimPending: string;
  readonly claimRunning: string;
  readonly runsDeadline: string;
  runsDone(kind: "completed" | "failed"): string;
  runChildren(id: string): string;
  idem(workflowName: string, key: string): string;
  step(id: string): string;
  stepChunk(id: string, field: string): string;
  steps(runId: string): string;
  sched(id: string): string;
  readonly schedsAll: string;
  readonly schedsDue: string;
  signalDelivery(stepAttemptId: string): string;
  signalDeliveryChunk(stepAttemptId: string): string;
  stage(uploadId: string): string;
  readonly wake: string;
}

/**
 * Build the key names of a namespace. The Lua library in `scripts/lib.ts`
 * builds the same names from `p`; keep the two in step.
 * @param prefix - Key prefix
 * @param namespaceId - Namespace
 * @returns Key builders
 * @throws {RangeError} When the prefix or namespace contains a brace, or the
 * prefix a colon
 */
export function keys(prefix: string, namespaceId: string): Keys {
  // "a:b" + "c" and "a" + "b:c" would otherwise share every key
  if (prefix.includes(":")) {
    throw new RangeError("keyPrefix must not contain ':'");
  }
  if (/[{}]/.test(prefix) || /[{}]/.test(namespaceId)) {
    throw new RangeError(
      "keyPrefix and namespaceId must not contain '{' or '}'",
    );
  }
  const p = `{${prefix}:${namespaceId}}`;
  // chunks live in their own key space, so no record id can spell another
  // record's chunk key
  const chunk = (recordKey: string, field: string): string =>
    `${p}:chunk:${recordKey.slice(p.length + 1)}:${field}`;
  return {
    p,
    run: (id) => `${p}:run:${id}`,
    chunk,
    runChunk: (id, field) => chunk(`${p}:run:${id}`, field),
    runsAll: `${p}:runs:all`,
    runsStatus: (status) => `${p}:runs:status:${status}`,
    runsWorkflow: (workflowName) => `${p}:runs:wf:${workflowName}`,
    claimPending: `${p}:claim:pending`,
    claimRunning: `${p}:claim:running`,
    runsDeadline: `${p}:runs:deadline`,
    runsDone: (kind) => `${p}:runs:done:${kind}`,
    runChildren: (id) => `${p}:run:${id}:children`,
    idem: (workflowName, key) =>
      `${p}:idem:${String(workflowName.length)}:${workflowName}:${key}`,
    step: (id) => `${p}:step:${id}`,
    stepChunk: (id, field) => chunk(`${p}:step:${id}`, field),
    steps: (runId) => `${p}:steps:${runId}`,
    sched: (id) => `${p}:sched:${id}`,
    schedsAll: `${p}:scheds:all`,
    schedsDue: `${p}:scheds:due`,
    signalDelivery: (stepAttemptId) => `${p}:sigdel:${stepAttemptId}`,
    signalDeliveryChunk: (stepAttemptId) =>
      chunk(`${p}:sigdel:${stepAttemptId}`, "data"),
    stage: (uploadId) => `${p}:stage:${uploadId}`,
    wake: `${p}:wake`,
  };
}
