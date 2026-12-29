import type { WorkflowRun } from "openworkflow/backend";

/** One worker slot asking for a run. */
export interface ClaimRequest {
  workerId: string;
  leaseDurationMs: number;
}

/** What one claim command returned. */
export interface ClaimManyResult {
  /** Claimed runs; each run's `workerId` names the slot it went to. */
  runs: Array<WorkflowRun>;
  /** When the next unclaimed run becomes available (epoch ms), if any. */
  nextAvailableAt: number | null;
  /** The server's clock when the claim ran (epoch ms). */
  now: number;
}

/** Waiting for work instead of returning an empty claim. */
export interface ClaimWait {
  /** Longest wait, in milliseconds. */
  waitMs: number;
  /**
   * Start listening for wake-ups; see `RedisExecutor.listenForWake`.
   * `readyTimeoutMs` bounds how long to wait for the subscription itself.
   */
  listen: (
    readyTimeoutMs: number,
  ) => Promise<((timeoutMs: number) => Promise<void>) | null>;
}

/** Shortest wait between two claims of one waiting slot. */
const MIN_WAIT_MS = 5;

/** Longest a claim waits for the wake-up subscription to come up. */
const READY_TIMEOUT_MS = 500;

type ClaimMany = (requests: Array<ClaimRequest>) => Promise<ClaimManyResult>;

interface Pending {
  request: ClaimRequest;
  resolve: (run: WorkflowRun | null) => void;
  reject: (error: unknown) => void;
}

/**
 * Collects the claim calls a worker makes in one tick (one per free
 * concurrency slot) and sends them as one command.
 */
export class ClaimBatcher {
  private readonly claimMany: ClaimMany;
  private readonly wait: ClaimWait | null;
  private queue: Array<Pending> = [];
  private scheduled = false;
  private stopped = false;

  constructor(claimMany: ClaimMany, wait?: ClaimWait) {
    this.claimMany = claimMany;
    this.wait = wait && wait.waitMs > 0 ? wait : null;
  }

  /** Stop waiting: claims in progress resolve without another attempt. */
  stop(): void {
    this.stopped = true;
  }

  claim(request: ClaimRequest): Promise<WorkflowRun | null> {
    return new Promise((resolve, reject) => {
      this.queue.push({ request, resolve, reject });
      if (!this.scheduled) {
        this.scheduled = true;
        setImmediate(() => {
          this.flush();
        });
      }
    });
  }

  private flush(): void {
    const queue = this.queue;
    this.queue = [];
    this.scheduled = false;

    // a claim command applies one lease duration to all its runs
    const byLease = new Map<number, Array<Pending>>();
    for (const pending of queue) {
      const group = byLease.get(pending.request.leaseDurationMs) ?? [];
      group.push(pending);
      byLease.set(pending.request.leaseDurationMs, group);
    }
    for (const group of byLease.values()) void this.send(group);
  }

  private async send(group: Array<Pending>): Promise<void> {
    try {
      const requests = group.map((pending) => pending.request);
      const leaseMs = requests[0]?.leaseDurationMs ?? 0;
      const waitMs = this.wait?.waitMs ?? 0;
      const started = performance.now();
      let runs: Array<WorkflowRun> = [];
      for (;;) {
        if (this.stopped) break;
        const remaining = waitMs - (performance.now() - started);
        // Listen before claiming, so a wake-up between the claim and the
        // wait is not missed. A subscription that is not up yet gets only a
        // moment: due work must not wait on it.
        const waitForWake =
          this.wait && remaining > 0
            ? await this.wait.listen(Math.min(remaining, READY_TIMEOUT_MS))
            : null;
        // stopped while subscribing: do not lease a run nobody will execute
        if (this.stopped) break;
        const claimed = await this.claimMany(requests);
        runs = claimed.runs;
        if (runs.length > 0 || !waitForWake || this.stopped) break;
        // subscribing and claiming took time out of the budget
        const left = waitMs - (performance.now() - started);
        if (left <= 0) break;
        // Wake for a change in the queue, or when the next delayed run,
        // lease or deadline is due. A lease taken by another worker during
        // this wait cannot expire sooner than one lease duration from now.
        const untilDue =
          claimed.nextAvailableAt === null
            ? left
            : claimed.nextAvailableAt - claimed.now;
        await waitForWake(
          Math.max(MIN_WAIT_MS, Math.min(left, untilDue, leaseMs)),
        );
      }
      // each claimed run goes to exactly one request, also when two requests
      // share a worker id
      const byWorker = new Map<string | null, Array<WorkflowRun>>();
      for (const run of runs) {
        const claimedBy = byWorker.get(run.workerId) ?? [];
        claimedBy.push(run);
        byWorker.set(run.workerId, claimedBy);
      }
      for (const pending of group) {
        pending.resolve(
          byWorker.get(pending.request.workerId)?.shift() ?? null,
        );
      }
    } catch (error) {
      for (const pending of group) pending.reject(error);
    }
  }
}
