# openworkflow-redis Backend Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Redis implementation of the OpenWorkflow `Backend` interface with a payload size policy, BullMQ-style retention, and a written account of its durability gaps.

**Architecture:** Each run, step attempt and schedule is a Redis hash; sorted sets index the claim queue, listings and due schedules. Every state transition is one Lua script. A small `RedisExecutor` adapter per transport (`ioredis` over TCP, `@upstash/redis` over HTTPS) runs scripts and reads; everything above it is shared. Storage-independent rules come from the shared helpers in `openworkflow/backend`, and behavior is ported method by method from the built-in SQLite backend.

**Tech Stack:** TypeScript 6, Node >= 22.22, `ioredis` 5 and `@upstash/redis` 1 (optional peers), `openworkflow` 0.12 (peer), Vitest 5, oxlint, prettier, Redis 7 in Docker.

**Spec:** `docs/superpowers/specs/2026-12-28-openworkflow-redis-backend-design.md`

## Global Constraints

- Peer ranges: `openworkflow >=0.12.0 <0.13.0`; optional peers `ioredis >=5 <6`, `@upstash/redis >=1 <2`. Node `>=22.22.0`. ESM only.
- One package. Entry points `openworkflow-redis/ioredis` and `openworkflow-redis/upstash`; there is no root export. Shared code never imports `ioredis` or `@upstash/redis`; only `src/ioredis/*` and `src/upstash/*` do.
- No single request carries more than one payload part of `maxPayloadBytes`.
- Every script replies with `nil` or one `cjson.encode`d string; executors return the parsed value. (`@upstash/redis` deserializes replies automatically; this keeps both transports identical.)
- Every key starts with `{<keyPrefix>:<namespaceId>}:` (defaults `ow`, `default`). No script touches a key outside its namespace's hash tag.
- Every write that changes state is a single Lua script. No `WATCH`/`MULTI`, no multi-round-trip transitions.
- Scripts read time from Redis `TIME`, never from the caller.
- Payloads are never silently dropped or truncated. The one exception is a serialized `error` over the limit (message and stack truncated).
- `stop()` never closes the caller's client. It closes only connections the backend opened itself (the `claimWaitMs` subscriber).
- Defaults: `maxPayloadBytes` 1_048_576, `oversizedPayload` `"error"`, `removeOnComplete` `false`, `removeOnFail` `false`, `claimWaitMs` 0.
- Reference for semantics: `node_modules/openworkflow/dist/sqlite/backend.js` and the suite in `node_modules/openworkflow/dist/testing/`. Reference for package shape: https://github.com/cliftonc/openworkflow-drizzle.
- Commit after each task, on a feature branch (not `main`).

## Review Focus

1. A payload exactly at `maxPayloadBytes`, and one byte over, containing multi-byte UTF-8: the first is accepted, the second is handled by the policy, and a chunk boundary never corrupts a character. (Task 2)
2. Two workers claiming at the same instant, and a worker completing a step or run after its lease expired and another worker reclaimed it: exactly one claim wins; the stale worker's write is rejected. (Task 4)
3. `removeOnComplete: true` on a child run whose parent is still waiting: the parent still gets the child's result. (Task 9)
4. Redis restarted or connection dropped mid-run with scripts not loaded (`NOSCRIPT`): the next call succeeds, on both transports. (Tasks 1, 11)
5. `oversizedPayload: "replay"` on a step that then sleeps: after resume the step function runs again and the workflow completes with the right value; with `"chunk"`, a 5x-limit output round-trips byte-identical. (Task 8)

---

## File Structure

| File | Responsibility |
| - | - |
| `src/executor.ts` | `RedisExecutor` interface (the transport seam) |
| `src/backend.ts` | `BackendCore`: option handling, one thin method per `Backend` method calling a script through a `RedisExecutor` and mapping the reply |
| `src/claim.ts` | Claim batching and the optional wait |
| `src/ioredis/index.ts`, `src/ioredis/executor.ts` | Entry point `openworkflow-redis/ioredis`: `BackendRedis`, `IoredisExecutor`; re-exports `PayloadTooLargeError`, `KeepRuns`, option types |
| `src/upstash/index.ts`, `src/upstash/executor.ts` | Entry point `openworkflow-redis/upstash`: `BackendUpstash`, `UpstashExecutor`; same re-exports |
| `src/keys.ts` | All key names, built from prefix + namespace |
| `src/payload.ts` | Size measurement, chunk split/join, `PayloadTooLargeError`, error truncation |
| `src/rows.ts` | Hash reply <-> `WorkflowRun` / `StepAttempt` / `WorkflowSchedule` |
| `src/retention.ts` | Normalize `KeepRuns` options into `{ age, count }` |
| `src/scripts/*.ts` | Lua sources as string constants, grouped: `runs.ts`, `lease.ts`, `steps.ts`, `signals.ts`, `schedules.ts`, `retention.ts`, plus `lib.ts` (shared Lua helpers prepended to each script) and `index.ts` (the `SCRIPTS` table: name -> `{ lua, numberOfKeys }`) |
| `test/support.ts` | Redis connection from `REDIS_URL` (default `redis://localhost:6379`), Upstash client from `UPSTASH_URL` / `UPSTASH_TOKEN` (defaults `http://localhost:8079`, `local-token`), fresh-namespace factories for both transports |
| `test/*.test.ts` | One file per task below |
| `compose.yaml` | `redis:7` with `--appendonly yes --maxmemory-policy noeviction` on 6379; `hiett/serverless-redis-http` on 8079 pointing at it (`SRH_MODE=env`, `SRH_TOKEN=local-token`, `SRH_CONNECTION_STRING=redis://redis:6379`) |
| `README.md`, `DURABILITY.md`, `bench/bench.ts` | Docs and benchmark |

### Key layout (`src/keys.ts`)

`P` = `{<keyPrefix>:<namespaceId>}`.

| Key | Type | Contents |
| - | - | - |
| `P:run:<id>` | hash | Run fields. JSON payload fields hold encoded JSON, or `@chunks:<n>` when chunked |
| `P:run:<id>:chunk:<field>` | list | Chunk parts in order |
| `P:stage:<uploadId>` | list | Chunk parts being uploaded, `EXPIRE` 3600 |
| `P:wake` | pub/sub channel | Published when a run becomes claimable now |
| `P:runs:all` | zset | member run id, score `createdAt` ms (listing order) |
| `P:runs:status:<status>` | zset | same members/scores, per status (counts, filtered lists) |
| `P:runs:wf:<workflowName>` | zset | same, per workflow name |
| `P:runs:claimable` | zset | member run id, score `availableAt` ms; holds pending runs and running runs (score = lease expiry) |
| `P:runs:done:completed`, `P:runs:done:failed` | zset | top-level finished runs, score `finishedAt` ms (retention) |
| `P:run:<id>:children` | set | child run ids (retention cascade) |
| `P:idem:<workflowName>:<key>` | string | run id, `PX` = idempotency period |
| `P:step:<id>` | hash | Step attempt fields |
| `P:step:<id>:chunk:<field>` | list | Chunk parts |
| `P:steps:<runId>` | zset | member step attempt id, score `createdAt` ms |
| `P:sched:<id>` | hash | Schedule fields |
| `P:scheds:all` | zset | member schedule id, score `createdAt` ms |
| `P:scheds:due` | zset | member schedule id, score `nextRunAt` ms (unpaused only) |
| `P:signal:*` | builder's choice | Signal waiters, deliveries, idempotency; port from SQLite tables |

---

### Task 1: Package scaffold, Redis harness, executor seam

**Files:**
- Create: `package.json`, `tsconfig.json`, `tsconfig.build.json`, `vitest.config.ts`, `oxlint.config.ts`, `prettier.config.js`, `.gitignore`, `compose.yaml`, `src/executor.ts`, `src/backend.ts`, `src/keys.ts`, `src/scripts/lib.ts`, `src/scripts/index.ts`, `src/ioredis/index.ts`, `src/ioredis/executor.ts`, `test/support.ts`
- Test: `test/keys.test.ts`, `test/scripts.test.ts`, `test/backend.test.ts`

**Interfaces:**
- Produces:
  - `keys(prefix: string, namespaceId: string): Keys` where `Keys` has `p: string` and one function per row of the key layout table (`run(id)`, `runChunk(id, field)`, `runsAll`, `runsStatus(status)`, `runsWorkflow(name)`, `runsClaimable`, `runsDone(kind: "completed" | "failed")`, `runChildren(id)`, `idem(workflowName, key)`, `step(id)`, `stepChunk(id, field)`, `steps(runId)`, `sched(id)`, `schedsAll`, `schedsDue`).
  - `src/executor.ts`:

    ```ts
    export interface RedisExecutor {
      /** Run a script from SCRIPTS by name; resolves to the parsed JSON reply or null. */
      run(name: string, keys: string[], args: Array<string | number>): Promise<unknown>;
      /** Run plain commands in one round trip; raw replies in order. */
      batch(commands: Array<[string, ...Array<string | number>]>): Promise<unknown[]>;
      /** Resolve when `channel` gets a message or `timeoutMs` passes. Absent when the transport cannot wait. */
      waitForWake?(channel: string, timeoutMs: number): Promise<void>;
      /** Release anything the executor opened itself; never the caller's client. */
      close(): Promise<void>;
    }
    ```

  - `SCRIPTS: Record<string, { lua: string; numberOfKeys: number }>` in `src/scripts/index.ts`; each `lua` has `LIB` prepended.
  - `class IoredisExecutor implements RedisExecutor` with `constructor(redis: Redis | Cluster)` — `defineCommand` for each entry of `SCRIPTS` (idempotent per client), `JSON.parse` on string replies. `waitForWake` arrives in Task 10.
  - `LIB` Lua helpers: `now_ms()` (from `TIME`), `hgetall_table(key)`.
  - `class BackendCore implements Backend` in `src/backend.ts` with `constructor(executor: RedisExecutor, options: BackendOptions)`; `BackendOptions = { namespaceId?: string; keyPrefix?: string; maxPayloadBytes?: number; oversizedPayload?: "error" | "chunk" | "replay"; removeOnComplete?: KeepRuns; removeOnFail?: KeepRuns }`; `KeepRuns = boolean | number | { age?: number; count?: number }`. All 27 methods throw `new Error("not implemented")` for now except `stop()`, which calls `executor.close()`.
  - `class BackendRedis extends BackendCore` in `src/ioredis/index.ts` with `constructor(options: BackendRedisOptions)`; `BackendRedisOptions = BackendOptions & { redis: Redis | Cluster; claimWaitMs?: number }`.
  - `package.json` `exports`: `"./ioredis"` -> `dist/ioredis/index.js`, `"./upstash"` -> `dist/upstash/index.js` (file added in Task 11); `peerDependenciesMeta` marks `ioredis` and `@upstash/redis` optional.
  - `test/support.ts`: `createRedis(): Redis`, `createBackend(overrides?: Partial<BackendRedisOptions>): BackendRedis` (namespace `randomUUID()`), `flushNamespace(redis, namespaceId)`.

- [ ] **Step 1:** Scaffold the package following openworkflow-drizzle's `package.json` scripts (`build`, `ci`, `format`, `lint`, `test`, `typecheck`), name `openworkflow-redis`, version `0.1.0`, license matching the repo's `LICENSE`. Add `compose.yaml`. Run `npm install` and `docker compose up -d`; `docker compose exec redis redis-cli ping` prints `PONG`.
- [ ] **Step 2:** Write `test/keys.test.ts`: `keys("ow", "ns1").run("abc") === "{ow:ns1}:run:abc"`; every key function's result starts with `"{ow:ns1}:"`.
- [ ] **Step 3:** Write `test/scripts.test.ts`: add a script `owNow` (`return cjson.encode(now_ms())`, 0 keys) to `SCRIPTS`; `new IoredisExecutor(redis).run("owNow", [], [])` resolves to a number within 5s of `Date.now()`; then run `SCRIPT FLUSH` and call again, expect success (Review Focus 4 — `defineCommand` falls back to `EVAL` on `NOSCRIPT`; the test pins that). `batch([["SET", k, "1"], ["GET", k]])` resolves to `["OK", "1"]`.
- [ ] **Step 4:** Write `test/backend.test.ts` wiring the official suite:

```ts
import { createBackend, createRedis } from "./support.js";
import { testBackend } from "openworkflow/testing";

const redis = createRedis();
testBackend({
  setup: async () => createBackend({ redis }),
  teardown: async (backend) => {
    await backend.stop();
  },
});
```

- [ ] **Step 5:** Run `npx vitest run test/keys.test.ts test/scripts.test.ts`; expect FAIL (modules missing). Implement `keys.ts`, `lib.ts`, `scripts/index.ts`, `IoredisExecutor`, the `BackendCore` stub, `BackendRedis`, `support.ts`. Re-run; expect PASS. `npx vitest run test/backend.test.ts` fails with "not implemented" — expected until Task 7.
- [ ] **Step 6:** `npm run typecheck && npm run lint` pass. Commit: `scaffold package, key layout and executor seam`.

### Task 2: Payload codec

**Files:**
- Create: `src/payload.ts`
- Test: `test/payload.test.ts`

**Interfaces:**
- Produces:
  - `class PayloadTooLargeError extends Error` with `name = "PayloadTooLargeError"`, `field: string`, `sizeBytes: number`, `maxPayloadBytes: number`; message `Payload "<field>" is <sizeBytes> bytes, over the <maxPayloadBytes> byte limit`.
  - `type Encoded = { kind: "inline"; value: string } | { kind: "chunks"; parts: string[] } | { kind: "replay" }`
  - `encodePayload(field: string, value: JsonValue | null, opts: { maxPayloadBytes: number; policy: "error" | "chunk" | "replay"; replayAllowed: boolean }): Encoded` — `JSON.stringify`, measure with `Buffer.byteLength`. At or under the limit: `inline`. Over: `"error"` throws; `"chunk"` returns parts each `<= maxPayloadBytes` bytes; `"replay"` returns `{ kind: "replay" }` when `replayAllowed`, otherwise throws.
  - `decodePayload(inline: string | null, parts: string[] | null): JsonValue | null`
  - `encodeError(error: SerializedError, maxPayloadBytes: number): string` — if over the limit, drop `stack` first, then cut `message` and append `… [truncated]` until it fits.
  - `CHUNK_MARKER_PREFIX = "@chunks:"`, `REPLAY_MARKER = "@replay"`.

- [ ] **Step 1:** Write failing tests:
  - a value whose encoding is exactly `maxPayloadBytes` → `inline`; one byte more with `"error"` → throws `PayloadTooLargeError` with correct `field`, `sizeBytes`, `maxPayloadBytes`.
  - `"chunk"` with limit 16 on `"é".repeat(40)`-containing value → every part `Buffer.byteLength <= 16`, and `decodePayload(null, parts)` deep-equals the input (Review Focus 1). Split on code-point boundaries so every part is itself a valid string (parts travel as JSON over the Upstash transport); a part may be shorter than the limit to avoid cutting a character. `maxPayloadBytes < 4` throws `RangeError`.
  - `"replay"` with `replayAllowed: false` → throws; `true` → `{ kind: "replay" }`.
  - `null` value → `inline` `"null"`.
  - `encodeError` with a 10 KB stack and limit 512 → result `<= 512` bytes, parses as JSON, keeps `name`, message ends with `… [truncated]` only if the message itself was cut.
- [ ] **Step 2:** Run `npx vitest run test/payload.test.ts`; FAIL. Implement. PASS.
- [ ] **Step 3:** Commit: `add payload size codec`.

### Task 3: Create, read, list and count runs

**Files:**
- Create: `src/rows.ts`, `src/scripts/runs.ts`
- Modify: `src/backend.ts`
- Test: `test/backend.test.ts` (official suite, filtered), `test/runs.test.ts`

**Interfaces:**
- Consumes: `keys`, `RedisExecutor`, `SCRIPTS`, `encodePayload` (policy `"error"` only in this task; chunk/replay storage arrives in Task 8 — route every payload through one private `BackendCore#encode(field, value, replayAllowed)` now so Task 8 changes one place).
- Produces:
  - `rowToWorkflowRun(hash: Record<string, string>): WorkflowRun`, `rowToStepAttempt(...)`, `rowToWorkflowSchedule(...)` in `rows.ts`. Dates are stored as epoch ms strings; absent/`""` means `null`.
  - Script `owCreateRun`: checks `idem` key (returns the existing run if present and it still exists), writes the hash, adds to `runsAll`, `runsStatus("pending")`, `runsWorkflow`, `runsClaimable`, sets `idem` with `PX DEFAULT_RUN_IDEMPOTENCY_PERIOD_MS`, and `SADD`s to the parent's `runChildren` when the run has a parent in the same namespace.
  - Methods: `createWorkflowRun`, `getWorkflowRun`, `listWorkflowRuns` (`decodeListCursor` + `buildPaginatedResponse`, fetching `limit + 1`; pick `runsAll`, `runsStatus`, `runsWorkflow`, or the intersection filtered in Lua when both filters are given), `countWorkflowRuns` (`ZCARD` per status → `toWorkflowRunCounts`).

- [ ] **Step 1:** Run the official suite's tests for these four methods: `npx vitest run test/backend.test.ts -t "createWorkflowRun|getWorkflowRun|listWorkflowRuns|countWorkflowRuns"`; FAIL with "not implemented". (Use the `describe` names actually present in `node_modules/openworkflow/dist/testing/backend.testsuite.js` for the `-t` filter.)
- [ ] **Step 2:** Write `test/runs.test.ts`: 20 concurrent `createWorkflowRun` calls with the same `idempotencyKey` and `workflowName` all return the same `id`, and `countWorkflowRuns().pending === 1`.
- [ ] **Step 3:** Implement, porting ordering and cursor semantics from the SQLite backend (order by `createdAt`, then `id`; when two runs share a millisecond the zset's member order must agree with the cursor's tie-break — if the suite shows it does not, store the score as ms and paginate by `(score, id)` in Lua).
- [ ] **Step 4:** Re-run both commands; PASS. Commit: `create, read, list and count workflow runs`.

### Task 4: Claim, lease, sleep, complete, fail, reschedule, cancel

**Files:**
- Create: `src/scripts/lease.ts`
- Modify: `src/backend.ts`
- Test: `test/backend.test.ts` (filtered), `test/lease.test.ts`

**Interfaces:**
- Consumes: Task 3 scripts and `rows.ts`; helpers `computeFailedWorkflowRunUpdate`, `resolveCancelWorkflowRunConflict`, `isTerminalStatus`, `requireRow`.
- Produces:
  - Lua helper in `lib.ts`: `owned_running(runKey, workerId, now)` → true only when status is `running`, `workerId` matches and the lease (`availableAt`) is in the future. Used by every worker-owned write here and in Task 5.
  - Lua helper `move_status(P, id, from, to)` keeping `runsStatus` zsets in step.
  - Lua helper `finish_run(P, id, kind)` (`kind` `"completed"` or `"failed"`): removes from `runsClaimable`, sets `finishedAt`, and for top-level runs adds to `runsDone(kind)`. Task 9 hooks retention in here.
  - Script `owClaimRuns`, taking `leaseDurationMs` and N worker ids: `ZRANGEBYSCORE runsClaimable -inf now LIMIT 0 N`, then per run the deadline check, set `running`, the next unused `workerId`, `attempts + 1`, `startedAt` if unset, score = `now + leaseDurationMs`. Replies `{ runs: [...], nextAvailableAt: <ms or null> }`, where `nextAvailableAt` is the lowest remaining score in `runsClaimable`.
  - `src/claim.ts`: `class ClaimBatcher` with `constructor(claimMany: (requests: Array<{ workerId: string; leaseDurationMs: number }>) => Promise<{ runs: WorkflowRun[]; nextAvailableAt: number | null }>)` and `claim(request): Promise<WorkflowRun | null>`. Calls made before the next `setImmediate` are sent as one `claimMany`; each caller gets the run assigned to its `workerId` or `null`. Requests with different `leaseDurationMs` go in separate calls. `claimWorkflowRun` delegates to it.
  - Every script that makes a run claimable now (`owCreateRun` with no future `availableAt`, signal delivery, child completion, cancel of a child's parent wait) calls Lua helper `wake(P)` = `PUBLISH P:wake 1`. Task 10 consumes it.
  - Scripts  `owExtendLease`, `owSleepRun`, `owCompleteRun`, `owFailRun`, `owRescheduleRun`, `owCancelRun`.
  - `failWorkflowRun` reads the run, calls `computeFailedWorkflowRunUpdate` in TypeScript, then applies the update in `owFailRun` guarded by `owned_running` (the guard makes the read-then-write safe).

- [ ] **Step 1:** Run the suite filtered to these methods; FAIL.
- [ ] **Step 2:** Write `test/lease.test.ts` (Review Focus 2):
  - create 1 run; 10 backends call `claimWorkflowRun` concurrently with distinct `workerId`s → exactly one non-null result.
  - create 3 runs; wrap the executor to count `run` calls; 10 `claimWorkflowRun` calls started in the same tick with distinct `workerId`s → exactly 1 `owClaimRuns` call, 3 non-null results each with a different `workerId` matching its caller, 7 nulls.
  - worker A claims with `leaseDurationMs: 50`; wait 100 ms; worker B claims the same run; then A's `completeWorkflowRun`, `extendWorkflowRunLease` and `sleepWorkflowRun` each reject, and B's `completeWorkflowRun` succeeds.
- [ ] **Step 3:** Implement, porting each method's conditions from the SQLite backend (deadline expiry on claim, the sleep/signal wake race in `sleepWorkflowRun`, cancel conflict resolution, waking a parent when a child finishes).
- [ ] **Step 4:** Re-run; PASS. Commit: `run lifecycle transitions`.

### Task 5: Step attempts

**Files:**
- Create: `src/scripts/steps.ts`
- Modify: `src/backend.ts`
- Test: `test/backend.test.ts` (filtered)

**Interfaces:**
- Consumes: `owned_running`, `rowToStepAttempt`, `BackendCore#encode`.
- Produces: scripts `owCreateStep`, `owCompleteStep`, `owFailStep`, `owSetStepChild`; methods `createStepAttempt`, `getStepAttempt`, `listStepAttempts`, `completeStepAttempt`, `failStepAttempt`, `setStepAttemptChildWorkflowRun`. Each write checks `owned_running` on the run and that the step belongs to it. `completeStepAttempt` passes `replayAllowed: true` to `encode` for `output`; every other field passes `false`.

- [ ] **Step 1:** Run the suite filtered to these six methods; FAIL.
- [ ] **Step 2:** Implement, porting from the SQLite backend. PASS.
- [ ] **Step 3:** Commit: `step attempts`.

### Task 6: Signals

**Files:**
- Create: `src/scripts/signals.ts`
- Modify: `src/backend.ts`, `src/keys.ts`
- Test: `test/backend.test.ts` (filtered)

**Interfaces:**
- Consumes: Tasks 4–5.
- Produces: `sendSignal`, `getSignalDelivery`; signal keys added to `Keys` under `P:signal:`. One script delivers to every waiting step attempt, records the delivery per step attempt, wakes the waiting runs (set their `runsClaimable` score to now), and honors `idempotencyKey`.

- [ ] **Step 1:** Run the suite filtered to signals; FAIL.
- [ ] **Step 2:** Implement, porting the SQLite backend's signal tables to keys. PASS.
- [ ] **Step 3:** Commit: `signals`.

### Task 7: Schedules and rerun; full suite green

**Files:**
- Create: `src/scripts/schedules.ts`
- Modify: `src/backend.ts`
- Test: `test/backend.test.ts` (unfiltered)

**Interfaces:**
- Consumes: `owCreateRun`; helpers `nextScheduleOccurrence`, `prepareWorkflowRerun`.
- Produces: `upsertWorkflowSchedule`, `getWorkflowSchedule`, `listWorkflowSchedules`, `pauseWorkflowSchedule`, `deleteWorkflowSchedule`, `enqueueScheduledRuns`, `rerunWorkflowRun`. `enqueueScheduledRuns` takes up to `limit` ids from `schedsDue` with score `< before`; for each, the next occurrence is computed in TypeScript and applied by a script that creates the run and advances `nextRunAt` only if `nextRunAt` is unchanged (compare-and-set), so two workers never enqueue the same occurrence. `rerunWorkflowRun` copies the kept step attempts into the new run inside one script.

- [ ] **Step 1:** Run `npx vitest run test/backend.test.ts`; the remaining failures are schedules and rerun.
- [ ] **Step 2:** Implement. Run `npx vitest run`; expect the whole official suite and all earlier tests PASS, zero skipped.
- [ ] **Step 3:** `npm run ci` passes. Commit: `schedules and rerun; official suite passes`.

### Task 8: Oversized payload storage — chunk and replay

**Files:**
- Modify: `src/backend.ts`, `src/rows.ts`, `src/scripts/lib.ts`, every script that writes a payload field
- Test: `test/oversize.test.ts`

**Interfaces:**
- Consumes: `encodePayload`, `decodePayload`, `encodeError`, `CHUNK_MARKER_PREFIX`, `REPLAY_MARKER`.
- Produces:
  - Staged upload in `BackendCore`: for a chunked field, generate `uploadId` (`randomUUID()`), then one `executor.batch([["RPUSH", stage(uploadId), part], ["EXPIRE", stage(uploadId), 3600]])` per part — one part per request. The record's script then receives `field`, `uploadId` and the expected part count.
  - Lua helper `write_payload(recordKey, field, inline, uploadId, count)`: for chunks, fail with `ERR chunk upload incomplete` unless `LLEN stage == count`, then `RENAME` the stage key to `<recordKey>:chunk:<field>`, `PERSIST` it, and set the hash field to `@chunks:<count>`. `Keys.stage(uploadId)` is added to `keys.ts`.
  - Lua helper `delete_record(recordKey)`: deletes the hash and every `:chunk:*` list named by its marker fields. All deletions (rerun, retention) use it.
  - Reads: `@chunks:<n>` fields are resolved with one `LINDEX` request per part (never one request for the whole list).
  - Replay: `owCompleteStep` stores `output = @replay`. `completeStepAttempt` returns the attempt with the real `output` (from memory). The worker serves any completed attempt in its history from cache (`history.findCached` in `worker/execution`), so `listStepAttempts` omits replay-marked attempts (they are kept out of `P:steps:<runId>` and tracked in `P:steps:<runId>:replayed` for cleanup). `getStepAttempt` still returns them, with `status: "completed"` and `output: null`. Consequence, recorded in `DURABILITY.md`: replayed attempts do not appear in step listings or the dashboard.
  - All serialized errors go through `encodeError`.

- [ ] **Step 1:** Write failing tests in `test/oversize.test.ts`, each with `maxPayloadBytes: 1024`:
  - `"error"`: `createWorkflowRun` with a 2 KB `input` rejects with `PayloadTooLargeError` (`field === "input"`) and `countWorkflowRuns().pending === 0`. Same for `completeStepAttempt` output, `completeWorkflowRun` output, `sendSignal` data.
  - `"chunk"`: a 5 KB `input`, step `output`, run `output` and signal `data` each round-trip deep-equal through `getWorkflowRun` / `listStepAttempts` / `getSignalDelivery`; `redis.keys("{ow:<ns>}:*:chunk:*")` is non-empty, every chunk element is `<= 1024` bytes, `redis.keys("{ow:<ns>}:stage:*")` is empty afterwards, and (with the executor wrapped to record calls) no single `run` or `batch` call carried more than 1024 bytes of payload.
  - `"chunk"`: delete the stage key between upload and commit (wrap the executor) → the call rejects and no run exists.
  - `"chunk"`: after `rerunWorkflowRun` discards a chunked step, its chunk key is gone.
  - `"replay"` end to end with a real `OpenWorkflow` client and worker (Review Focus 5): a workflow runs step `big` (returns `"x".repeat(5000)`, increments a counter), then `step.sleep` 100 ms, then returns `big.length`. Expect result `5000` and counter `=== 2`.
  - `"replay"`: a 2 KB run `input` still rejects with `PayloadTooLargeError`.
  - `failWorkflowRun` with a 5 KB error stack succeeds and the stored error is `<= 1024` bytes.
- [ ] **Step 2:** Run; FAIL. Implement. `npx vitest run` — everything PASS including the official suite.
- [ ] **Step 3:** Commit: `chunk and replay policies for oversized payloads`.

### Task 9: Retention

**Files:**
- Create: `src/retention.ts`, `src/scripts/retention.ts`
- Modify: `src/backend.ts`, `src/scripts/lib.ts` (`finish_run`)
- Test: `test/retention.test.ts`

**Interfaces:**
- Consumes: `finish_run`, `delete_record`, `runsDone`, `runChildren`.
- Produces:
  - `normalizeKeep(option: KeepRuns | undefined): { age: number | null; count: number | null } | null` — `false`/`undefined` → `null` (keep all); `true` → `{ age: null, count: 0 }`; `n` → `{ age: null, count: n }`; object → as given (`age` in seconds). Negative or non-finite numbers throw `RangeError` from the `BackendRedis` constructor.
  - Lua helper `remove_run(P, id)`: recursively removes `runChildren`, the run's step attempts and their chunks, signal records, the run's entries in every index, then the run hash. Leaves `idem` keys to expire.
  - Lua helper `trim_done(P, kind, age, count, now)`: removes runs in `runsDone(kind)` older than `age` and beyond the newest `count`, at most 100 per call.
  - `finish_run` calls `trim_done` for its kind. `completed` uses `removeOnComplete`; `failed` and `canceled` use `removeOnFail` and share `runsDone("failed")`.
  - Child runs (those with a parent step attempt) are never added to `runsDone`; they go only through the parent's `remove_run`.
  - `owClaimRuns` also calls `trim_done` for both kinds, so `age` is enforced on idle queues whenever any worker polls.

- [ ] **Step 1:** Write failing tests:
  - `normalizeKeep` table above, including `RangeError` on `-1` and `{ age: NaN }`.
  - `removeOnComplete: true`: complete a run → `getWorkflowRun` returns `null`; `redis.keys("{ow:<ns>}:*")` contains no key mentioning the run id or its step ids.
  - `removeOnComplete: 2`: complete 5 runs → the 2 newest remain, `countWorkflowRuns().completed === 2`.
  - `removeOnFail: { age: 1 }`: fail a run (retries exhausted), wait 1.2 s, call `claimWorkflowRun` → the run is gone. A canceled run behaves the same.
  - `removeOnComplete: { age: 3600, count: 1 }`: complete 3 → 1 remains.
  - `removeOnComplete: true`, failed run → still present (options are independent).
  - End to end with a real worker (Review Focus 3): parent workflow runs a child via `step.runWorkflow` and returns the child's output, backend `removeOnComplete: true` → parent's result equals the child's output; afterwards neither run exists.
  - Defaults: complete a run → still present.
- [ ] **Step 2:** Run; FAIL. Implement. `npx vitest run` all PASS.
- [ ] **Step 3:** Commit: `BullMQ-style retention for finished runs`.

### Task 10: `claimWaitMs` — wait instead of poll (ioredis)

**Files:**
- Modify: `src/claim.ts`, `src/ioredis/executor.ts`, `src/ioredis/index.ts`, `src/backend.ts`
- Test: `test/claim-wait.test.ts`

**Interfaces:**
- Consumes: `ClaimBatcher`, `wake(P)` publishes on `P:wake`, `nextAvailableAt` from `owClaimRuns`.
- Produces:
  - `IoredisExecutor#waitForWake(channel, timeoutMs)`: lazily creates one subscriber with `redis.duplicate()`, subscribes once per channel, resolves all current waiters on any message or each on its own timeout. `close()` quits the subscriber and resolves pending waiters.
  - `ClaimBatcher` gains `constructor(claimMany, wait?: { waitMs: number; waitForWake: (timeoutMs: number) => Promise<void> })`. When a batch returns zero runs and `waitMs > 0`: wait `min(waitMs, nextAvailableAt - now)` (skip the wait when that is `<= 0`), then call `claimMany` once more and return its result. Batches with at least one run return immediately.
  - `BackendRedisOptions.claimWaitMs` (default 0; negative or non-finite throws `RangeError`). `BackendCore#stop()` ends waits in progress, so pending `claimWorkflowRun` calls resolve `null`.

- [ ] **Step 1:** Write failing tests, all with `claimWaitMs: 5000`:
  - `claimWorkflowRun` on an empty namespace is still pending after 200 ms; then `createWorkflowRun` from a second backend → the claim resolves with that run within 500 ms.
  - create a run with `availableAt` 300 ms ahead → the claim resolves with it between 250 ms and 1000 ms later, with no other activity.
  - `stop()` while a claim is waiting → the claim resolves `null` within 500 ms, and the caller's `redis.status` is still `"ready"`.
  - executor call counter: one idle claim over 1 s issues at most 2 `owClaimRuns` calls.
  - `claimWaitMs: 0` → an empty claim resolves `null` in under 100 ms and no subscriber connection is created (`CLIENT LIST` count unchanged).
- [ ] **Step 2:** Run `npx vitest run test/claim-wait.test.ts`; FAIL. Implement. `npx vitest run` all PASS.
- [ ] **Step 3:** Commit: `claimWaitMs: wait for wake-up instead of polling`.

### Task 11: Upstash REST transport

**Files:**
- Create: `src/upstash/index.ts`, `src/upstash/executor.ts`
- Modify: `package.json` (dev dependency `@upstash/redis`), `test/support.ts`
- Test: `test/upstash.test.ts`, `test/cross-transport.test.ts`

**Interfaces:**
- Consumes: `RedisExecutor`, `SCRIPTS`, `BackendCore`.
- Produces:
  - `class UpstashExecutor implements RedisExecutor` with `constructor(redis: import("@upstash/redis").Redis)`. `run`: `EVALSHA` with the SHA-1 of the script source (computed once with `node:crypto`), falling back to `EVAL` when the error message contains `NOSCRIPT`. `batch`: `redis.pipeline()`. No `waitForWake`. `close()` resolves. Replies already deserialized by the client are returned as they are; string replies are `JSON.parse`d — the result must equal what `IoredisExecutor` returns for the same script.
  - `class BackendUpstash extends BackendCore` with `constructor(options: BackendUpstashOptions)`; `BackendUpstashOptions = BackendOptions & { redis: Redis }`. Passing `claimWaitMs` is a type error.
  - `createUpstashBackend(overrides?)` in `test/support.ts`.

- [ ] **Step 1:** Write `test/upstash.test.ts`: the official suite via `testBackend` with `createUpstashBackend`; plus `SCRIPT FLUSH` through the TCP client then `createWorkflowRun` through Upstash succeeds (Review Focus 4).
- [ ] **Step 2:** Write `test/cross-transport.test.ts`, both backends on the same namespace:
  - a run created with `BackendUpstash` is returned field-for-field equal by `BackendRedis#getWorkflowRun`, and the reverse.
  - a run created with `BackendUpstash` (with a 5 KB input, `oversizedPayload: "chunk"`, `maxPayloadBytes: 1024`) is claimed and completed with `BackendRedis`; `BackendUpstash#getWorkflowRun` then shows `status: "completed"` and the output.
  - a `BackendRedis` claim waiting with `claimWaitMs: 5000` is woken within 500 ms by `BackendUpstash#createWorkflowRun`.
- [ ] **Step 3:** Run both; FAIL. Implement. Expect PASS. If the proxy container behaves differently from the documented `@upstash/redis` behavior for a case, note it in `DURABILITY.md` rather than special-casing the proxy.
- [ ] **Step 4:** Re-run `test/oversize.test.ts` and `test/retention.test.ts` parameterized over both transports (`describe.each` on the two factories); PASS. `npm run ci` passes. Commit: `Upstash REST transport`.

### Task 12: Eviction check, documentation, benchmark

**Files:**
- Modify: `src/backend.ts`
- Create: `README.md` (replace if a stub exists), `DURABILITY.md`, `bench/bench.ts`
- Test: `test/eviction.test.ts`

**Interfaces:**
- Produces: `BackendRedis#checkConfiguration(): Promise<{ maxmemoryPolicy: string | null; ok: boolean }>` (ioredis entry point only; `BackendUpstash` has no check) — runs `CONFIG GET maxmemory-policy`; `ok` is true only for `noeviction`; returns `{ maxmemoryPolicy: null, ok: true }` when `CONFIG` is not permitted (managed Redis). Called once, lazily, before the first write; when not ok, logs once via `console.warn`: `openworkflow-redis: maxmemory-policy is "<policy>"; workflow state can be evicted. Set it to "noeviction".`

- [ ] **Step 1:** Write failing test: `CONFIG SET maxmemory-policy allkeys-lru` → `checkConfiguration()` returns `{ maxmemoryPolicy: "allkeys-lru", ok: false }` and the first `createWorkflowRun` warns exactly once across two calls; restore `noeviction` in `afterAll`. Implement. PASS.
- [ ] **Step 2:** Write `bench/bench.ts`: runs N (default 1000) one-step workflows through a real worker and prints runs/sec, p50/p95 time per run, and the number of Redis commands an idle worker at concurrency 10 issues in 10 s. Flags `--transport ioredis|upstash` and `--claim-wait-ms`. `npm run bench` executes it. Run it once and keep the output for the README.
- [ ] **Step 3:** Write `README.md`: install, usage (client + worker) for each entry point, a transport comparison table and the recommended Upstash setup (edge client on REST, worker on TCP, one database), a Polling section (claim batching, `claimWaitMs`, and the measured idle command counts from Step 2), every option with its default, the three `oversizedPayload` modes with the replay warning (side effects repeat; idempotent steps only) directly under the option, retention shapes with the three examples from the spec and the consequences (`result()` on a removed run, idempotency keys, rerun), child-run cascade, Cluster note (one namespace = one slot), supported versions, link to `DURABILITY.md`.
- [ ] **Step 4:** Write `DURABILITY.md` covering every bullet under "Documentation" in the spec, each as: the gap, what a workflow observes when it happens, and the mitigation. Include the error-truncation exception, the replay-visibility choice made in Task 8, and an Upstash section (request size limits, per-command billing and idle polling cost using the measured command counts, REST latency, no `claimWaitMs`, no eviction check; link to Upstash's pricing and limits pages instead of quoting figures). The speed section states only numbers measured in Step 2, with the machine and Redis settings used, and says no comparison was run unless one was.
- [ ] **Step 5:** `npm run ci` passes. Commit: `eviction check, docs and benchmark`.
