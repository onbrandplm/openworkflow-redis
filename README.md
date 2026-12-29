# openworkflow-redis

A Redis backend for [OpenWorkflow](https://openworkflow.dev). It stores workflow
runs, step attempts, signals and schedules in Redis instead of PostgreSQL or
SQLite, over either of two transports:

- `openworkflow-redis/ioredis`: TCP, for workers and any long-running Node
  process. Works with a single Redis and hosted Redis that accepts TCP
  connections (Upstash included). Designed for Redis Cluster, but not tested
  against one.
- `openworkflow-redis/upstash`: the Upstash REST API, for starting runs,
  sending signals and reading results from serverless code and other places
  that cannot hold a TCP connection.

Both use the same keys and scripts, so they can share one database.

> [!WARNING]
> Redis is not a durable store in the way PostgreSQL is. A crash, a failover or
> an eviction can lose workflow state that was already acknowledged. Read
> [DURABILITY.md](DURABILITY.md) before using this for work you cannot afford to
> repeat or lose.

> [!NOTE]
> OpenWorkflow's backend API is experimental and can change in a minor release.
> This package supports `openworkflow >=0.12.0 <0.13.0`.

## Install

```sh
npm install openworkflow-redis openworkflow ioredis
# and/or, for the REST transport
npm install @upstash/redis
```

`ioredis` and `@upstash/redis` are optional peer dependencies; install the one
you import. Requires Node 22.22 or later and Redis 6.2 or later (tested on 7.4).

## Usage

```ts
import { Redis } from "ioredis";
import { OpenWorkflow } from "openworkflow";
import { BackendRedis } from "openworkflow-redis/ioredis";

const redis = new Redis(process.env.REDIS_URL);
const backend = new BackendRedis({ redis, claimWaitMs: 5000 });
const ow = new OpenWorkflow({ backend });

const greet = ow.defineWorkflow({ name: "greet" }, async ({ input, step }) => {
  return await step.run({ name: "hello" }, () => `hello ${input.name}`);
});

const worker = ow.newWorker({ concurrency: 10 });
await worker.start();

const handle = await greet.run({ name: "world" });
console.log(await handle.result());

// stop the backend first: it ends a claim that is waiting for work
await backend.stop();
await worker.stop();
await redis.quit(); // the backend never closes your client
```

From serverless code, against the same database:

```ts
import { Redis } from "@upstash/redis";
import { defineWorkflowSpec, OpenWorkflow } from "openworkflow";
import { BackendUpstash } from "openworkflow-redis/upstash";

// the spec alone is enough to start a run; the worker holds the function
const greet = defineWorkflowSpec<{ name: string }, string>({ name: "greet" });

const backend = new BackendUpstash({ redis: Redis.fromEnv() });
const ow = new OpenWorkflow({ backend });
const handle = await ow.runWorkflow(greet, { name: "serverless" });
```

## Choosing a transport

|                                      | `openworkflow-redis/ioredis` | `openworkflow-redis/upstash`                    |
| ------------------------------------ | ---------------------------- | ----------------------------------------------- |
| Connection                           | TCP, persistent              | HTTPS request per call                          |
| Needs a TCP connection               | Yes                          | No                                              |
| Works with                           | Any Redis 6.2+               | Upstash                                         |
| Latency per call                     | Lowest                       | One HTTPS round trip                            |
| `claimWaitMs` (wait instead of poll) | Yes                          | No                                              |
| Eviction policy check on first use   | Yes                          | No                                              |
| Intended for                         | Workers                      | Clients: start runs, send signals, read results |

On Upstash, the recommended setup is workers on `ioredis` (Upstash accepts TCP)
and serverless callers on the REST transport, sharing one database. A worker
can run on the REST transport, but it is slower, cannot wait for work, and
every poll is a billed request.

Both entry points, like OpenWorkflow's own client, use Node APIs
(`node:crypto`, `Buffer`). They run on Node, on serverless functions with a
Node runtime, and on runtimes with Node compatibility such as Cloudflare
Workers with `nodejs_compat`. They do not load on runtimes without those
APIs, such as Vercel's Edge runtime. Only Node was tested.

The REST transport is tested against a local REST proxy
([serverless-redis-http](https://github.com/hiett/serverless-redis-http)) in
front of Redis 7, not against Upstash's hosted service. The scripts rely on
`TIME`, `PUBLISH`, `COPY` and `RENAME` inside `EVAL`; confirm your plan allows
them before relying on it.

## Options

Both transports take:

| Option             | Default     | Meaning                                                                 |
| ------------------ | ----------- | ----------------------------------------------------------------------- |
| `redis`            | required    | Your `ioredis` or `@upstash/redis` client. The backend never closes it. |
| `namespaceId`      | `"default"` | Separates independent sets of runs in one database.                     |
| `keyPrefix`        | `"ow"`      | First part of every key. Must not contain `:`, `{` or `}`.              |
| `maxPayloadBytes`  | `1048576`   | Largest payload stored in one piece. See below.                         |
| `oversizedPayload` | `"error"`   | What to do with a larger payload: `"error"`, `"chunk"` or `"replay"`.   |
| `removeOnComplete` | `false`     | Which completed runs to keep. See Retention.                            |
| `removeOnFail`     | `false`     | Which failed and canceled runs to keep. See Retention.                  |

`openworkflow-redis/ioredis` also takes:

| Option        | Default | Meaning                                                              |
| ------------- | ------- | -------------------------------------------------------------------- |
| `claimWaitMs` | `0`     | Longest an empty claim waits for work before returning. See Polling. |

Every key is `{<keyPrefix>:<namespaceId>}:...`. The braces are a Redis Cluster
hash tag: all keys of a namespace live in one slot, so a namespace does not
spread across a cluster. Use several namespaces to spread load.

## Payload size limit

Most Redis hosts limit the size of a value or of a whole request. A payload
here is one JSON value: a run's `input`, `output`, `context` or `config`; a
step's `output`, `config` or `context`; signal `data`; a schedule's `input`.
Its size is the UTF-8 byte length of its JSON encoding, checked before anything
is written. Set `maxPayloadBytes` below your host's limit, leaving about
1 KiB for the rest of the request (command, key names, small fields). It must
be an integer of at least 64.

### `oversizedPayload: "error"` (default)

The call rejects with `PayloadTooLargeError` and nothing is written.

```ts
import { PayloadTooLargeError } from "openworkflow-redis/ioredis";

try {
  await workflow.run(hugeInput);
} catch (error) {
  if (error instanceof PayloadTooLargeError) {
    console.log(error.field, error.sizeBytes, error.maxPayloadBytes);
  }
}
```

A step that returns too much fails like any other failing step and follows its
retry policy. The limit applies to each payload. A request that carries several
payloads, each under the limit, can still be larger than the limit.

### `oversizedPayload: "chunk"`

The payload is split into parts of at most `maxPayloadBytes`, measured as the
JSON string the REST transport sends (so escaped quotes and backslashes count),
uploaded one request per part, then attached to its record atomically. Reads fetch one part
per request and reassemble. In this mode no single write request carries more
than `maxPayloadBytes` of payload, also when several smaller payloads belong to
one record. The cost is one extra round trip per part, on writes and on reads.

Parts that were uploaded but never attached (the process died in between)
expire after an hour.

### `oversizedPayload: "replay"`

Applies to **the output of function steps (`step.run`) only**. Every other
payload behaves as `"error"`, including the result of a signal wait or a child
workflow, which cannot be recomputed.

> [!CAUTION]
> The step's output is not stored, so **the step function runs again every time
> the workflow resumes**: after a sleep, a retry, a signal, a child workflow, or
> a worker crash. Its side effects repeat. Use this only for steps that are
> idempotent and cheap to recompute, such as reading a large document that the
> next step reduces to something small.

The execution that ran the step still receives its real output. A replayed
attempt is left out of `listStepAttempts` and therefore the dashboard; it can
still be read with `getStepAttempt`, where its `output` is `null`.

### Errors are truncated, not rejected

A serialized error over the limit is shortened so the failure can always be
recorded: the stack is dropped first, then extra fields, then the message is
cut and marked `… [truncated]`. This is the only payload that is ever altered.

## Retention

Finished runs stay in Redis until you remove them, and Redis keeps everything
in memory. `removeOnComplete` and `removeOnFail` take the same shapes as
BullMQ's options:

```ts
// remove as soon as the run finishes
new BackendRedis({ redis, removeOnComplete: true, removeOnFail: true });

// keep the newest 1000 completed and 5000 failed runs
new BackendRedis({ redis, removeOnComplete: 1000, removeOnFail: 5000 });

// bound by age (seconds), count, or both; either bound removes a run
new BackendRedis({
  redis,
  removeOnComplete: {
    age: 3600, // keep up to 1 hour
    count: 1000, // keep up to 1000 runs
  },
  removeOnFail: {
    age: 24 * 3600, // keep up to 24 hours
  },
});
```

- `removeOnComplete` covers completed runs. `removeOnFail` covers failed and
  canceled runs. `false` or leaving the option out keeps everything.
- Removing a run removes its step attempts, signal deliveries, chunks,
  idempotency key and index entries.
- A finished child run is not removed on its own. It goes when its parent run
  goes, because the parent reads the child's result. A child that is still
  executing when its parent is removed carries on, and is then treated as a
  top-level run. So is a child whose parent lives in another namespace.
- Counts are enforced when a run finishes. Ages are enforced when a run
  finishes and whenever any worker polls for work.
- The options belong to the backend instance, not the database. Give every
  process that finishes or claims runs the same options. Runs that finished
  while an option was unset are not tracked for removal.

What you give up when runs are removed:

- `handle.result()` and `getWorkflowRun` find nothing once a run is gone. With
  `removeOnComplete: true` a caller polling for the result can miss it
  entirely. Use a count or an age if anything reads results.
- The idempotency key of a removed run no longer deduplicates; the same key
  starts a new run.
- A removed run cannot be rerun.

## Polling

OpenWorkflow's worker polls: when idle it asks for work every 0.5 to 1 second,
once per free concurrency slot, and checks schedules once a second. That loop
belongs to the worker, so a backend cannot remove it, only make it cheap.

- **Claim batching (always on).** The claims a worker makes in one tick are
  sent as one command, whatever its concurrency.
- **`claimWaitMs` (ioredis only).** An empty claim waits on a pub/sub
  notification instead of returning. A run that becomes available wakes a
  waiting worker at once instead of on its next poll, and delayed runs wake it
  when they are due. This uses one extra connection per backend, which the
  backend opens and closes itself. If that connection is not up, workers poll
  as usual.

  Call `backend.stop()` before `worker.stop()`. The worker's loop sits inside
  the waiting claim, so on its own `worker.stop()` can take up to `claimWaitMs`.

Measured with `npm run bench`, one idle worker at concurrency 10 over 10
seconds (ioredis):

| Setting             | Calls to Redis |
| ------------------- | -------------- |
| `claimWaitMs: 0`    | 22 (2.2/s)     |
| `claimWaitMs: 5000` | 12 (1.2/s)     |

The same idle worker at concurrency 100 made 23 calls in 10 seconds, so the
count does not grow with concurrency. The calls that remain with `claimWaitMs`
are mostly the worker's once-a-second schedule check, which a backend cannot
change.

## Performance

`npm run bench` runs one-step workflows through a real worker. On an Apple M6
laptop, Redis 7.4 in Docker Desktop with `appendonly yes`, one worker process.
"Calls per run" is every script call the server saw for this workload, from
creating a run to completing it, including the benchmark's own progress
checks. Retries, extra steps and chunked payloads add calls:

| Transport                  | Concurrency | Time per run, claim to completion (p50 / p95) | Throughput  | Calls per run |
| -------------------------- | ----------- | --------------------------------------------- | ----------- | ------------- |
| ioredis                    | 10          | 8 ms / 12 ms                                  | 127 runs/s  | 5.5           |
| ioredis                    | 100         | 24 ms / 32 ms                                 | 1236 runs/s | 5.0           |
| Upstash REST (local proxy) | 10          | 19 ms / 26 ms                                 | 119 runs/s  | 5.5           |

Throughput at a given concurrency is set mostly by the worker's poll loop, not
by Redis: a worker with no free slot waits for its next poll. The REST numbers
come from a proxy on the same machine and say nothing about latency to a hosted
Upstash database.

No comparison with the PostgreSQL or SQLite backends was run. Measure your own
workload before assuming this is faster for it.

## Examples

[examples/](examples) is a runnable demo: two workers, the OpenWorkflow
dashboard, a cron job, PDF invoices, emails through Mailpit, retries, a human
approval signal, and a command to start each job.

## Development

```sh
docker compose up -d   # Redis on 6399, REST proxy on 8079
npm install
npm run ci             # format, lint, typecheck, build, test
npm run bench
```

The tests run OpenWorkflow's official backend suite against both transports,
plus tests for payload limits, retention, claim batching and waiting, and
cross-transport use. `REDIS_URL`, `UPSTASH_URL` and `UPSTASH_TOKEN` override
the defaults.

### Commits and releases

Commit messages follow [Conventional Commits](https://www.conventionalcommits.org)
(`fix: ...`, `feat: ...`, `docs: ...`). A git hook checks each commit locally,
and CI checks every pull request title. Squash-merge pull requests, so the
title becomes the commit on `main`.

Releases are driven by those commits:

1. On each push to `main`, release-please opens or updates a release pull
   request. It bumps the version in `package.json` and writes `CHANGELOG.md`:
   `fix` is a patch, `feat` a minor, and `feat!` or a `BREAKING CHANGE` footer
   a major (a minor while the version is below 1.0).
2. Merging that pull request creates the `vX.Y.Z` tag and the GitHub release,
   reruns CI, and publishes to npm with provenance.

One-time setup on GitHub: add an `NPM_TOKEN` repository secret, and allow
Actions to create pull requests (Settings → Actions → General → Workflow
permissions).

## License

MIT
