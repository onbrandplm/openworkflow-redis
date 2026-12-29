// One worker process. Start as many as you like: `npm run worker`, or
// `npm run dev` for two workers and the dashboard.
import { backend, ow, shutdown } from "./backend.js";
import { registerWorkflows } from "./workflows/index.js";

const name = process.env["WORKER_NAME"] ?? `worker-${String(process.pid)}`;
const concurrency = Number(process.env["WORKER_CONCURRENCY"] ?? 5);
const registered = registerWorkflows(ow);

const { maxmemoryPolicy, ok } = await backend.checkConfiguration();
if (!ok)
  console.warn(`[${name}] maxmemory-policy is ${String(maxmemoryPolicy)}`);

const worker = ow.newWorker({ concurrency });
await worker.start();
console.log(
  `[${name}] started with concurrency ${String(concurrency)}: ${registered.join(", ")}`,
);

let stopping = false;
async function stop(): Promise<void> {
  if (stopping) return;
  stopping = true;
  console.log(`[${name}] stopping`);
  // the backend first: it ends a claim that is waiting for work
  await backend.stop();
  await worker.stop();
  await shutdown();
}
process.on("SIGINT", () => void stop());
process.on("SIGTERM", () => void stop());
