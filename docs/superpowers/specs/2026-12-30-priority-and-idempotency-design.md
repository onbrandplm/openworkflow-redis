# Run priority and idempotency rules

## Why

OpenWorkflow 0.12 has no run priority and a fixed 24-hour idempotency period.
Its client always sends `config: {}`, so nothing can be passed per call. This
backend decides claim order and deduplication itself, so both can be
configured on the backend, per workflow name.

## Goals

- Some workflows are claimed before others (priority), without interrupting
  running work and without claiming a run before it is due.
- Waiting runs can gain priority over time (aging) so low priorities are not
  starved, up to a cap.
- A workflow can have its own idempotency lifetime, scope and strategy.
- A backend with none of the new options behaves exactly as 1.0.0 does, on
  the same stored data.

## Non-goals

- Per-call options (a wrapper around `runWorkflow`). Not built now.
- Reserved worker capacity for high priorities. Follow-up.
- Changing a run's priority after it is created.

## Options

```ts
new BackendRedis({
  redis,
  aging: { rate: 1, maxPriority: "Highest" },
  idempotency: { ttl: "24h", scope: "all", strategy: "returnExisting" },
  workflows: {
    "urgent-report": { priority: "High", maxAge: "2s" },
    "sync-account": { idempotency: { scope: "active", strategy: "supersede" } },
  },
});
```

- `RunPriority`: Immediate 1000, Urgent 500, Highest 300, High 200, Normal 100,
  Low 50, Lowest 10. A priority is one of these names or an integer from 0 to
  1,000,000. Default Normal.
- `aging.rate`: priority points gained per second of waiting. Default 0 (off).
- `aging.maxPriority`: the most aging or `maxAge` can raise a run to. Default
  Highest. A run whose own priority is at or above it does not age.
- `workflows[name].maxAge`: after waiting this long the run is raised to
  `aging.maxPriority`, whatever the rate. Milliseconds, or a duration string in
  OpenWorkflow's format.
- `idempotency` (root and per workflow, merged field by field): `ttl`
  (milliseconds or a duration string, default 24h), `scope` (default `all`),
  `strategy` (default `returnExisting`).

## Priority rules

1. Only runs that are due (`availableAt` has passed) are considered.
2. Highest effective priority first.
3. At equal priority, the 1.0.0 order: never-claimed runs before resumed ones,
   then earliest `availableAt`, then earliest created. For runs created without
   a delay this is creation order.
4. Nothing running is interrupted.
5. Effective priority = `min(maxPriority, priority + rate × seconds waited)`,
   where waiting starts at `availableAt`. A retry or a resumed run keeps its
   priority and starts waiting again at its new `availableAt`.
6. A child run gets the higher of its parent's priority and its own
   workflow's (same namespace only).
7. Scheduled runs and reruns use their workflow's configured priority.

### Storage

- A run hash gains `priority` (absent means 100), `maxAgeMs` and, while raised
  by `maxAge`, `boostedTo`.
- Claim queues are per priority level. Level 100 uses the existing
  `claim:pending` and `claim:running`, so data written by 1.0.0 needs no
  migration. Other levels use `claim:pending:<level>` and
  `claim:running:<level>`, and `claim:levels` lists the levels in use.
- `claim:boost` orders runs by the time their `maxAge` runs out. Each claim
  raises a bounded number of runs that have passed it.
- Aging needs no extra index. Within one level and queue the head has waited
  longest, so it has that level's highest effective priority. A claim compares
  the heads of the levels.
- `aging` reaches the scripts in ARGV[2] next to the retention options. It is
  read by whichever process claims, so processes should agree on it.

## Idempotency rules

Applies when a run is created with an idempotency key. The record is per
workflow name and key, as before.

A run counts as **pending** until it is first claimed, **running** from then
until it finishes (including sleeping and waiting for a retry), then
completed, failed or canceled.

Scope: which existing runs count as a duplicate.

| scope | counts |
| --- | --- |
| `pending` | pending |
| `active` | pending, running |
| `completed` | pending, running, completed |
| `all` | every status |

A finished run counts only for `ttl` after it finished. An existing run that
does not count is left alone and a new run is created; the key then points at
the new run.

Strategy: what happens to a run that counts.

| existing | returnExisting | updatePending | cancelAndReplace | supersede |
| --- | --- | --- | --- | --- |
| pending | return | update | replace | update |
| running | return | return | replace | replace |
| finished | return | return | return | return |

- **update** replaces the pending run's input, `availableAt` and `deadlineAt`
  with the new request's and returns it.
- **replace** cancels the existing run, creates a new one and returns the new
  one.

Calls made on the user's behalf:

- A run created by a parent workflow step always uses `all` and
  `returnExisting`. OpenWorkflow relies on that key to find the child again.
- The rules apply only to workflows covered by an `idempotency` option (root
  or their own). Without one, a key holds for 24 hours from the run's
  creation and goes when retention removes the run, exactly as in 1.0.0.
  OpenWorkflow's backend test suite requires the first of these, so it could
  not become the new default.
- With the rules on, a keyed top-level run that retention removes is still
  remembered, without its payloads, until its `ttl` ends. Children's keys go
  with the run.

## Left to the builder

Validation messages, key names beyond those above, test layout.
