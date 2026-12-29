import { randomUUID } from "node:crypto";
import { parseArgs } from "node:util";

// Benchmark: one-step workflows through a real worker, and how many Redis
// calls an idle worker makes. Run with `npm run bench -- [flags]`.
//
//   --transport ioredis|upstash   (default ioredis)
//   --runs N                      (default 1000)
//   --concurrency N               (default 10)
//   --claim-wait-ms N             (default 0; ioredis only)
//   --idle-seconds N              (default 10)
//
// Needs the Redis from compose.yaml (REDIS_URL, default redis://127.0.0.1:6399)
// and, for upstash, the REST proxy (UPSTASH_URL / UPSTASH_TOKEN).
import { Redis as UpstashRedis } from "@upstash/redis";
import { Redis } from "ioredis";
import { OpenWorkflow } from "openworkflow";

import { BackendRedis } from "../dist/ioredis/index.js";
import { BackendUpstash } from "../dist/upstash/index.js";

const { values } = parseArgs({
  options: {
    transport: { type: "string", default: "ioredis" },
    runs: { type: "string", default: "1000" },
    concurrency: { type: "string", default: "10" },
    "claim-wait-ms": { type: "string", default: "0" },
    "idle-seconds": { type: "string", default: "10" },
  },
});
const transport = values.transport;
const runs = Number(values.runs);
const concurrency = Number(values.concurrency);
const claimWaitMs = Number(values["claim-wait-ms"]);
const idleSeconds = Number(values["idle-seconds"]);

const redis = new Redis(process.env["REDIS_URL"] ?? "redis://127.0.0.1:6399");
const namespaceId = randomUUID();
const backend =
  transport === "upstash"
    ? new BackendUpstash({
        redis: new UpstashRedis({
          url: process.env["UPSTASH_URL"] ?? "http://127.0.0.1:8079",
          token: process.env["UPSTASH_TOKEN"] ?? "local-token",
        }),
        namespaceId,
      })
    : new BackendRedis({ redis, namespaceId, claimWaitMs });

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

/** Script calls the server has received (every backend operation is one). */
async function scriptCalls(): Promise<number> {
  const info = await redis.info("commandstats");
  let total = 0;
  for (const command of ["evalsha", "eval"]) {
    const match = new RegExp(`cmdstat_${command}:calls=(\\d+)`).exec(info);
    total += match ? Number(match[1]) : 0;
  }
  return total;
}

function percentile(sorted: Array<number>, p: number): number {
  return (
    sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))] ?? 0
  );
}

const client = new OpenWorkflow({ backend });
const workflow = client.defineWorkflow<{ n: number }, number>(
  { name: "bench" },
  async ({ input, step }) =>
    await step.run({ name: "double" }, () => input.n * 2),
);

console.log(
  `transport=${transport} runs=${String(runs)} concurrency=${String(concurrency)} claimWaitMs=${String(claimWaitMs)}`,
);

// ---- throughput -----------------------------------------------------------
// count from before the runs are created, so creation is part of the cost
const callsBefore = await scriptCalls();
for (let index = 0; index < runs; index++) await workflow.run({ n: index });
const worker = client.newWorker({ concurrency });
const started = performance.now();
await worker.start();
for (;;) {
  const counts = await backend.countWorkflowRuns();
  if (counts.completed + counts.failed >= runs) break;
  await sleep(20);
}
const elapsedMs = performance.now() - started;
const callsPerRun = ((await scriptCalls()) - callsBefore) / runs;

const durations: Array<number> = [];
let after: string | undefined;
do {
  const page = await backend.listWorkflowRuns(
    after ? { limit: 500, after } : { limit: 500 },
  );
  for (const run of page.data) {
    if (run.startedAt && run.finishedAt) {
      durations.push(run.finishedAt.getTime() - run.startedAt.getTime());
    }
  }
  after = page.pagination.next ?? undefined;
} while (after);
durations.sort((a, b) => a - b);

console.log(
  `throughput: ${((runs / elapsedMs) * 1000).toFixed(0)} runs/s over ${(elapsedMs / 1000).toFixed(2)} s`,
);
console.log(
  `time per run (claim to completion): p50 ${String(percentile(durations, 0.5))} ms, p95 ${String(percentile(durations, 0.95))} ms`,
);
console.log(`script calls per run: ${callsPerRun.toFixed(1)}`);

// ---- idle polling ---------------------------------------------------------
await sleep(2000); // let the worker settle into its idle backoff
const idleBefore = await scriptCalls();
await sleep(idleSeconds * 1000);
const idleCalls = (await scriptCalls()) - idleBefore;
console.log(
  `idle worker (concurrency ${String(concurrency)}): ${String(idleCalls)} script calls in ${String(idleSeconds)} s (${(idleCalls / idleSeconds).toFixed(1)}/s)`,
);

await backend.stop();
await worker.stop();
const leftover = await redis.keys(`{ow:${namespaceId}}:*`);
for (let index = 0; index < leftover.length; index += 500) {
  await redis.del(...leftover.slice(index, index + 500));
}
redis.disconnect();
