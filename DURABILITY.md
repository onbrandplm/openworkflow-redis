# What you give up by using Redis

OpenWorkflow promises durable execution: a step that completed is not run
again, and a run that was accepted is eventually executed. With PostgreSQL that
promise rests on a synchronous, write-ahead-logged commit. Redis does not make
the same promise by default, and some of it cannot be configured back.

Each section below names a gap, what a workflow sees when it bites, and what
you can do about it. Use this backend where repeating or losing a small amount
of recent work is acceptable. Do not use it as the only record of something
that must not happen twice, such as a payment, unless the step itself is
idempotent.

## Recent writes can be lost in a crash

Redis acknowledges a write before it is on disk.

| Persistence                               | What a crash can lose              |
| ----------------------------------------- | ---------------------------------- |
| None                                      | Everything                         |
| RDB snapshots only                        | Everything since the last snapshot |
| AOF, `appendfsync everysec` (AOF default) | About the last second              |
| AOF, `appendfsync always`                 | Normally nothing acknowledged      |

What a workflow sees, depending on which write was lost:

- **A step completion.** The step runs again when the run is next executed.
  Its side effects happen twice.
- **A run creation.** The caller got a handle, but the run is gone. Nothing
  reports this. `handle.result()` fails with a not-found error.
- **A run completion.** The run is executed again from its last surviving step.
- **A signal.** The waiting step never receives it and times out, if it has a
  timeout.
- **A removal or a cancellation.** The run comes back, or runs after all.

Mitigation: `appendonly yes` at minimum. `appendfsync always` closes most of
the window at the cost of a disk sync on every write, which lowers throughput
considerably; measure it with `npm run bench` on your hardware. Write steps so
that running them twice is safe.

## Failover can lose acknowledged writes

Replication is asynchronous. If the primary fails before a replica has received
a write, the promoted replica does not have it. The symptoms are the ones
above, and also:

- **A lost claim.** Two workers can execute the same run for a while: the one
  that claimed it on the old primary, and one that claims it again on the new.
  The first worker's later writes are rejected only once the second has
  claimed the run.

`WAIT` and `min-replicas-to-write` narrow this window. They do not close it,
and this backend does not call `WAIT`. Redis Cluster and Sentinel have the same
property.

## Commands the client sends twice

Both clients send a command again when they did not get its reply: ioredis
after a reconnect (`autoResendUnfulfilledCommands`, on by default), and
`@upstash/redis` when a request fails (`retry`, five attempts by default). If
the first copy did run, Redis runs the script twice. You do not need to turn
either setting off:

Every call carries an operation id, generated once, so each copy of a command
has the same one.

- **Claims.** A repeat within 60 seconds returns the runs the first execution
  leased, as long as each lease is still that one, and leases nothing new.
- **Creating a run or a step attempt** with an id that already exists returns
  the existing record and changes nothing. A run that finished and was removed
  by retention in the meantime is remembered for 60 seconds, without its
  payloads, and is not created again. The same holds for a create that an
  idempotency key answered with an earlier run.
- **Sleeping, completing, failing or rescheduling a run, or extending its
  lease.** A repeat returns the
  run as it is now and writes nothing, even if the same worker slot has claimed
  the run again since.
- **Sending a signal.** A repeat returns the first answer and delivers to
  nobody, including waiters that registered since, with or without an
  idempotency key.
- **Registering, pausing, resuming or deleting a schedule.** A repeat returns
  the schedule as it is now and writes nothing, so it cannot overwrite a newer
  change or delete a schedule registered again since. Enqueueing due runs
  reports the same count both times.
- **Chunk parts** are stored by index, so a repeated part is stored once.
- **Everything else** checks the state it expects before writing, so the
  repeat does nothing.

Operation ids are kept for 60 seconds, one small key per claim that leased a
run, per run transition, per heartbeat, per signal and per schedule change. A repeat that arrives later than that
is not recognised as one. One case still reports an error after succeeding: a
repeated call that finished a run which retention removed in the same step,
when that run was created more than 60 seconds earlier. The stored state is
correct; the worker logs the error.

## The eviction policy must be `noeviction`

With any other `maxmemory-policy`, Redis under memory pressure deletes keys it
chooses. Here those are runs, steps, queue indexes and chunks, and deleting one
of them leaves the rest inconsistent: a run that is never claimed, a step that
silently reruns, a payload that cannot be read (`Chunk missing`).

With `noeviction`, writes fail with an out-of-memory error instead. Workflows
stall and calls reject, but existing state stays intact.

`BackendRedis` (ioredis) reads the policy on first use and logs one warning if
it is not `noeviction`. `await backend.checkConfiguration()` returns
`{ maxmemoryPolicy, ok }` if you would rather fail at startup. Hosts that
refuse `CONFIG GET` report `{ maxmemoryPolicy: null, ok: true }`, which means
"unknown", not "safe". The Upstash REST transport does not check; look at your
database's eviction setting, and keep it off.

## History lives in memory

Every run, step attempt and payload occupies RAM until it is removed. Nothing
is removed unless you set `removeOnComplete` and `removeOnFail` (see the
README). Without them, memory grows until writes fail.

Not bounded by retention:

- Runs that never finish (pending, sleeping, waiting on a signal with no
  timeout).
- Signal idempotency records, for one day. Sending a signal with an
  idempotency key leaves a small record of the runs it reached. For 24 hours a
  send with the same signal name and key returns those runs and delivers
  nothing; after that it is a new send. The SQL backends keep the record for
  as long as the signal row exists.
- Idempotency records of removed runs, when `idempotency` rules are on. A
  keyed run that retention removes is remembered, without its payloads, until
  its `ttl` ends.
- Runs that finished while the retention option was unset. Setting the option
  later does not go back for them.

Retention is configured per backend instance. If one process sets
`removeOnComplete` and another does not, runs finished by the second are kept
forever.

## A namespace does not shard

Redis has no transactions across cluster slots, and every state transition
here is one atomic script. So all keys of a namespace share one hash tag and
one slot: a namespace lives on one shard, and its throughput and memory are
bounded by that shard. Spread load by using several namespaces.

Two further consequences:

- The scripts build key names from the hash tag instead of declaring each key.
  Every key is in the declared key's slot, so this works on Redis Cluster, but
  it has not been tested against a cluster, and proxies or hosts that require
  every key to be declared will reject the scripts.
- A parent and child workflow in different namespaces are updated by separate
  calls, not atomically. If the process dies between a child finishing and its
  parent being woken, the parent waits until its step's timeout. For
  retention, a child in another namespace is treated as a top-level run: it
  can be removed before its parent has read its result.

## No queries, migrations or point-in-time recovery

- Listing supports what OpenWorkflow's API asks for: by status, by workflow
  name, by creation time. Anything else means scanning. There is no SQL to
  answer "which runs touched customer 42".
- There is no schema version and no migration tool. A future release that
  changes the key layout may not read old data. Drain a namespace, or start a
  new one, before upgrading across such a release.
- Backups are whatever your Redis provides (RDB files, host snapshots). There
  is no way to restore to a chosen moment between snapshots.

## Clocks

Due times, leases and retention ages use the Redis server's clock, so workers
with skewed clocks agree with each other. Two things still use the caller's
clock: the timestamps a caller passes in (`availableAt`, deadlines, sleep
durations computed by the worker), and the 24-hour run idempotency window. A
caller whose clock is far off schedules work early or late by that amount. On
failover to a server with a different clock, leases and due times shift by the
difference.

## Payload limits

- `maxPayloadBytes` is checked per payload in `"error"` and `"replay"` modes.
  A request carrying several payloads can exceed a host's request limit even
  though each payload passed. Only `"chunk"` mode bounds the whole write.
- Replies are not bounded. Listing runs or step attempts, or claiming a run,
  returns inline payloads together and can exceed a host's response limit.
  Use small pages when payloads are large.
- `"replay"` mode re-executes the step function on every resume, and its side
  effects with it. Replayed attempts do not appear in step listings or the
  dashboard, so nothing shows that a replay happened, and a run cannot be
  rerun from a replayed step.
- Oversized errors are truncated instead of rejected, so a failure can always
  be recorded. The stored error may lack its stack or extra fields.
- In `"chunk"` mode, a run removed by retention in the same call that finished
  it returns `null` for its chunked fields other than the output.

## Upstash and other hosted Redis

- **Request size.** Hosted plans cap the size of a request and of a value. Set
  `maxPayloadBytes` below your plan's limit, and prefer `"chunk"` mode, which
  is the only one that bounds a whole request. See
  [Upstash's documentation](https://upstash.com/docs/redis) and
  [pricing](https://upstash.com/pricing) for current figures.
- **Per-command billing.** Every script call is billed. A one-step run
  measured here cost 5.5 calls from creation to completion; retries, more
  steps and chunked payloads add to that. An idle worker made 2.2 calls a
  second, about 190,000 a day, and 1.2 a second (about 104,000 a day) with
  `claimWaitMs`.
  These are per worker process.
- **REST latency.** Each call over REST is an HTTPS round trip. A run makes
  several in sequence, so latency to the database multiplies.
- **No `claimWaitMs` over REST.** It needs a persistent connection. Run workers
  on the ioredis transport.
- **Not verified against Upstash.** The REST transport was tested against a
  local REST proxy in front of Redis 7. Behaviour on Upstash's service,
  including `TIME` and `PUBLISH` inside scripts and how a missing script is
  reported, has not been tested. Each script is sent to the server once
  before its first use. If a later call fails and the script is no longer on
  the server (restart, `SCRIPT FLUSH`), it is sent again and the call
  repeated. A failed call whose script is on the server is not repeated,
  because it may already have run; the error goes to the caller.
- **Durability** on a hosted service is whatever that service provides. Read
  its documentation with the sections above in mind.

## Speed

The reason to accept all of the above is that Redis is expected to be faster
than a relational backend. What was measured (`npm run bench`), on an Apple M6
laptop with Redis 7.4.12 in Docker Desktop (`appendonly yes`, `appendfsync
everysec`, `noeviction`), one worker process, one-step workflows:

| Transport                  | Runs | Concurrency | Time per run, claim to completion (p50 / p95) | Throughput  | Calls per run |
| -------------------------- | ---- | ----------- | --------------------------------------------- | ----------- | ------------- |
| ioredis                    | 1000 | 10          | 8 ms / 12 ms                                  | 127 runs/s  | 5.5           |
| ioredis, `claimWaitMs` 5 s | 1000 | 10          | 7 ms / 11 ms                                  | 129 runs/s  | 5.5           |
| ioredis                    | 1000 | 100         | 24 ms / 32 ms                                 | 1236 runs/s | 5.0           |
| Upstash REST (local proxy) | 300  | 10          | 19 ms / 26 ms                                 | 119 runs/s  | 5.5           |

What these numbers do not show:

- **No comparison was run** against the PostgreSQL or SQLite backends. "Faster"
  remains an expectation, not a result.
- Throughput at a fixed concurrency is limited by the worker's poll loop, which
  is the same for every backend.
- `appendfsync always` was not measured.
- Everything ran on one machine, with no network between worker and Redis.
