# openworkflow-redis: design

Date: 2026-12-28. Status: approved in conversation.

## Intent

A Redis implementation of the OpenWorkflow `Backend` interface
(`openworkflow/backend`, 0.12.x), modeled on
[openworkflow-drizzle](https://github.com/cliftonc/openworkflow-drizzle).
The reason to use it is speed: lower latency per step than PostgreSQL or
SQLite, for workflows where weaker durability is an acceptable trade.

## Goals

- Pass the official `testBackend` suite from `openworkflow/testing` against a
  real Redis.
- Enforce a per-payload size limit with a typed error and a configurable
  policy for oversized payloads.
- BullMQ-style retention options for finished runs.
- Two transports from one package: `ioredis` (TCP, primary) and Upstash REST
  (`@upstash/redis`), sharing keys and scripts so both can use one database.
- Make the worker's polling cheap: one command per idle tick, and on
  `ioredis` an optional wait that removes idle polling.
- Document every durability and behavior gap versus the SQL backends.

## Non-goals

- Supporting openworkflow versions outside `>=0.12.0 <0.13.0`.
- Owning the Redis connection: the caller passes the client.
- A monorepo or separate packages per transport.
- Removing the worker's poll loop itself (it lives in OpenWorkflow).
- Migrating data between backends.

## Anti-goals

- Silently dropping or truncating a payload.
- Claiming durability Redis does not provide.
- Any state transition that is not atomic (two workers claiming one run, a
  worker completing a step after losing its lease).

## Constraints

- Every transition the SQL backends do in one statement is one Lua script
  here.
- All keys of a namespace share one hash tag, `{ow:<namespaceId>}`, so every
  script is single-slot and Redis Cluster works.
- Storage-independent rules come from the shared helpers
  (`computeFailedWorkflowRunUpdate`, `prepareWorkflowRerun`,
  `resolveCancelWorkflowRunConflict`, `nextScheduleOccurrence`,
  `isTerminalStatus`, `decodeListCursor`, `buildPaginatedResponse`,
  `toWorkflowRunCounts`, `requireRow`), so behavior matches the built-in
  backends.
- Time comes from Redis (`TIME`) inside scripts, not from worker clocks.
- Everything above the transport (scripts, key layout, payload handling,
  retention) is shared. A transport is a small adapter: run a named script,
  run a batch of reads, optionally wait for a wake-up.
- No single request may carry more than one payload part of
  `maxPayloadBytes`; hosted Redis limits whole requests, not only values.

## Approaches

1. **Hashes + sorted sets + Lua scripts (chosen).** Each run and step attempt
   is a hash; sorted sets index the claim queue, lease expiry, listings and
   schedules; one Lua script per transition. Fast, atomic, Cluster-safe.
2. **Redis Streams with consumer groups for the queue.** Gives delivery
   tracking for free, but runs need delayed availability, re-queue on lease
   expiry and conditional updates that Streams do not model; state would
   still live in hashes and scripts. More parts, no gain.
3. **`WATCH`/`MULTI` optimistic transactions instead of Lua.** No scripts to
   maintain, but several round trips per transition and retry loops under
   contention, which defeats the point of choosing Redis.

Chosen: 1.

## Public API

One package, two entry points; `ioredis` and `@upstash/redis` are optional
peer dependencies and only the one imported is loaded.

```ts
import { BackendRedis } from "openworkflow-redis/ioredis";
// or: import { BackendUpstash } from "openworkflow-redis/upstash";
//     new BackendUpstash({ redis /* @upstash/redis client */, ...same options })

const backend = new BackendRedis({
  redis,                       // ioredis client (Redis or Cluster), required
  claimWaitMs: 0,              // ioredis only, see Polling
  namespaceId: "default",      // optional
  keyPrefix: "ow",             // optional
  maxPayloadBytes: 1_048_576,  // optional, default 1 MiB
  oversizedPayload: "error",   // "error" | "chunk" | "replay", default "error"
  removeOnComplete: false,     // retention, see below
  removeOnFail: false,
});
```

`stop()` does not close the client the caller passed in.

### Payload limit

A payload is one JSON value: run `input`, `output`, `context`, `config`;
step `output`, `config`, `context`; signal `data`; a serialized `error`.
Size is the UTF-8 byte length of its JSON encoding, measured in the client
before any write.

- `"error"` (default): throw `PayloadTooLargeError` (exported; carries
  `field`, `sizeBytes`, `maxPayloadBytes`). Nothing is written.
- `"chunk"`: split the encoded value into parts of at most
  `maxPayloadBytes`. Parts are uploaded one request each under staging keys
  that expire after one hour, then the record's script moves them into place
  atomically and fails if any part is missing, so a record never exists
  without all its parts. Reads fetch one part per request and reassemble.
  Chunks are deleted with their record.
- `"replay"`: for step `output` only. The attempt is recorded as completed,
  the output is not stored, and the attempt is left out of the history the
  worker replays from, so the step function runs again on each resume. The
  current execution still receives the real value. Listings mark such
  attempts so they are visible. All other fields behave as `"error"`.
  Only safe for idempotent steps; the README must say so prominently.

Errors are payloads too. A serialized error over the limit is truncated
(message and stack) rather than rejected, because failing to record a
failure would strand the run. This is the single exception to "never
truncate" and is documented.

### Retention

BullMQ's `KeepJobs` shape, per backend:

```ts
removeOnComplete: true                        // remove as soon as it completes
removeOnComplete: 1000                        // keep the newest 1000
removeOnComplete: { age: 3600, count: 1000 }  // age in seconds; either bound removes
removeOnFail:     { age: 24 * 3600 }
```

- `false` / unset keeps everything (default, and what the test suite runs
  with).
- `removeOnComplete` covers `completed` runs. `removeOnFail` covers `failed`
  and `canceled` runs (our call: BullMQ has no canceled state).
- Removing a run removes its step attempts, chunks, signal records and index
  entries in one script.
- Child runs are never removed on their own; they are removed with their
  parent, because the parent reads the child's result.
- Trimming happens inside the finishing transition plus an opportunistic
  sweep for `age`, not through key TTLs (TTLs would leave index entries
  behind).
- Documented consequences of aggressive removal: `handle.result()` on a
  removed run finds nothing, idempotency keys of removed runs no longer
  dedupe, reruns of removed runs are impossible.

## Transports

| | `openworkflow-redis/ioredis` | `openworkflow-redis/upstash` |
| - | - | - |
| Client | `ioredis` 5, Redis or Cluster | `@upstash/redis` (HTTPS) |
| Intended for | Workers, and any long-running Node process | Starting runs, sending signals and reading results from edge or serverless code |
| Latency per call | Lowest | One HTTPS round trip |
| `claimWaitMs` | Supported | Not available (no blocking or subscribe) |
| Startup eviction check | Yes | Skipped (`CONFIG` unavailable) |

A worker can run on the Upstash transport; it is slower and pays for every
poll, and the docs say so. Mixed use (edge client on REST, worker on TCP,
same Upstash database) is the recommended Upstash setup.

## Polling

The worker polls `claimWorkflowRun` once per free concurrency slot per tick,
every 0.5 to 1 second when idle, and checks schedules every second.

- **Claim batching (both transports, always on).** Claim calls made in the
  same tick are collected and sent as one script call that claims up to N
  runs for N worker ids. An idle tick costs one command.
- **`claimWaitMs` (ioredis only, default 0 = off).** When a batch claims
  nothing, the backend waits for a wake-up before returning, for at most
  `claimWaitMs` or until the next delayed run is due, whichever is sooner,
  then tries once more. Every script that makes a run claimable now
  publishes on a per-namespace channel. Uses one extra subscriber connection
  created with `redis.duplicate()`, which the backend owns and closes in
  `stop()`. `stop()` also ends any wait in progress.

## Documentation

`README.md`: install, usage, options, size policy, retention.
`DURABILITY.md`: the gaps and what each means for a workflow:

- AOF `everysec` or RDB-only persistence loses recent writes on crash; a lost
  step completion means the step re-runs, a lost run creation means the run
  is silently gone. Recommended settings (`appendonly yes`,
  `appendfsync always` for the strongest guarantee, and its cost).
- Asynchronous replication loses acknowledged writes on failover; `WAIT`
  narrows but does not close this.
- `maxmemory-policy` must be `noeviction`; anything else can evict workflow
  state. The backend checks this at startup and warns.
- No multi-key transactions across slots; hence one hash tag per namespace,
  hence a namespace does not shard across a cluster.
- History is bounded by memory; retention options exist for that.
- No ad hoc querying, no schema migrations, no point-in-time recovery.
- Replay mode re-executes side effects.
- Upstash: request size limits, per-command billing and what idle polling
  costs, REST latency versus TCP, no `claimWaitMs`.
- A speed section with a benchmark script, stating measured numbers only.

## Testing

- `testBackend` against Redis 7 in Docker (compose file in the repo), a fresh
  namespace per `setup()`, run once per transport. The Upstash run goes
  through a local REST proxy container (`hiett/serverless-redis-http`) in
  front of the same Redis, so no Upstash account is needed.
- Claim batching (N parallel claims issue one command), `claimWaitMs`
  (pickup without waiting for the next poll; `stop()` during a wait), and a
  run created through one transport and executed through the other.
- Own tests: each oversize mode per payload field, chunk reassembly and
  cleanup, replay re-execution through a real worker, each retention shape,
  child-run cascade, concurrent claims.

## Left to the builder

Key layout and index names, script organization, package tooling (follow the
Drizzle example: tsc build, vitest, oxlint, prettier), how the `age` sweep is
scheduled, benchmark harness.
