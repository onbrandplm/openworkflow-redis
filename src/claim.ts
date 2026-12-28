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
}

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
  private queue: Array<Pending> = [];
  private scheduled = false;

  constructor(claimMany: ClaimMany) {
    this.claimMany = claimMany;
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
      const { runs } = await this.claimMany(
        group.map((pending) => pending.request),
      );
      const byWorker = new Map(runs.map((run) => [run.workerId, run]));
      for (const pending of group) {
        pending.resolve(byWorker.get(pending.request.workerId) ?? null);
      }
    } catch (error) {
      for (const pending of group) pending.reject(error);
    }
  }
}
