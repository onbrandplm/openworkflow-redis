import { createHash } from "node:crypto";

import type { Redis } from "@upstash/redis";

import type { RedisCommand, RedisExecutor } from "../executor.js";
import { SCRIPTS } from "../scripts/index.js";

/**
 * Runs scripts and commands over the Upstash REST API. HTTP cannot hold a
 * subscription, so this transport has no `listenForWake`.
 */
export class UpstashExecutor implements RedisExecutor {
  private readonly redis: Redis;
  private readonly shas = new Map<string, string>();
  /** Scripts whose source is being sent right now. */
  private readonly loading = new Map<string, Promise<unknown>>();
  /** When each script's source was last sent. */
  private readonly loadedAt = new Map<string, number>();

  constructor(redis: Redis) {
    this.redis = redis;
  }

  async run(
    name: string,
    keys: Array<string>,
    args: Array<string | number>,
  ): Promise<unknown> {
    const script = SCRIPTS[name];
    if (!script) throw new Error(`Unknown script ${name}`);
    let sha = this.shas.get(name);
    if (!sha) {
      sha = createHash("sha1").update(script.lua).digest("hex");
      this.shas.set(name, sha);
    }
    const textArgs = args.map(String);
    const started = performance.now();
    let reply: unknown;
    try {
      reply = await this.redis.evalsha(sha, keys, textArgs);
    } catch (error) {
      // Only a call that could not have run is sent again. One whose
      // response was lost may have done its work, and repeating a claim
      // would lease runs that nobody then executes.
      if (await this.missedCache(sha, started, error)) {
        reply = await this.load(sha, () =>
          this.redis.eval(script.lua, keys, textArgs),
        );
      } else if (this.loadedSince(sha, started)) {
        reply = await this.redis.evalsha(sha, keys, textArgs);
      } else {
        throw error;
      }
    }
    // the client deserializes replies unless told not to; accept both
    return typeof reply === "string"
      ? (JSON.parse(reply) as unknown)
      : (reply ?? null);
  }

  /**
   * Whether a failed EVALSHA failed because the script is not on the server
   * (first use, restart, SCRIPT FLUSH). Servers and proxies word that error
   * differently, so when the message does not say, ask the server.
   */
  private async missedCache(
    sha: string,
    started: number,
    error: unknown,
  ): Promise<boolean> {
    if (error instanceof Error && error.message.includes("NOSCRIPT")) {
      return true;
    }
    // another call is loading it, or loaded it while this one was in flight
    const loading = this.loading.get(sha);
    if (loading) {
      await loading.catch(ignore);
      return false;
    }
    if (this.loadedSince(sha, started)) return false;
    const [cached] = await this.redis.exec<Array<number>>([
      "SCRIPT",
      "EXISTS",
      sha,
    ]);
    return Number(cached) !== 1;
  }

  /** Whether a load of this script finished after the given moment. */
  private loadedSince(sha: string, moment: number): boolean {
    return (this.loadedAt.get(sha) ?? -1) >= moment;
  }

  /** Send the script source, and let concurrent calls know it is on its way. */
  private async load(
    sha: string,
    send: () => Promise<unknown>,
  ): Promise<unknown> {
    const sending = send();
    this.loading.set(sha, sending);
    try {
      return await sending;
    } finally {
      this.loading.delete(sha);
      this.loadedAt.set(sha, performance.now());
    }
  }

  async batch(commands: Array<RedisCommand>): Promise<Array<unknown>> {
    const replies: Array<unknown> = [];
    // one request per command, in order: a later command may depend on an
    // earlier one, and no request should carry more than one payload part
    for (const command of commands) {
      replies.push(await this.redis.exec(command));
    }
    return replies;
  }

  async close(): Promise<void> {
    // HTTP: nothing to release
  }
}

function ignore(): void {
  // the call that sent the source reports its own failure
}
