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
  /** Scripts sent to the server by this executor, by hash. */
  private readonly loads = new Map<string, Promise<void>>();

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
    // Loading is harmless to repeat, running is not. So the script is put on
    // the server before its first run, and a run is only repeated when it is
    // certain that it did not happen.
    await this.load(sha, script.lua);
    let reply: unknown;
    try {
      reply = await this.redis.evalsha(sha, keys, textArgs);
    } catch (error) {
      // A failed run whose script is on the server may have done its work
      // and lost the response; repeating a claim would lease runs that
      // nobody then executes. It is repeated only if the script was gone
      // (restart, SCRIPT FLUSH).
      if (!(await this.wasMissing(sha, error))) throw error;
      this.loads.delete(sha);
      await this.load(sha, script.lua);
      reply = await this.redis.evalsha(sha, keys, textArgs);
    }
    // the client deserializes replies unless told not to; accept both
    return typeof reply === "string"
      ? (JSON.parse(reply) as unknown)
      : (reply ?? null);
  }

  /** Put a script on the server, once per executor and hash. */
  private load(sha: string, lua: string): Promise<void> {
    let loading = this.loads.get(sha);
    if (!loading) {
      loading = this.redis.exec(["SCRIPT", "LOAD", lua]).then(
        () => undefined,
        (error: unknown) => {
          this.loads.delete(sha);
          throw error;
        },
      );
      this.loads.set(sha, loading);
    }
    return loading;
  }

  /**
   * Whether a failed EVALSHA failed because the script was not on the
   * server. Servers and proxies word that error differently, so when the
   * message does not say, ask the server.
   */
  private async wasMissing(sha: string, error: unknown): Promise<boolean> {
    if (error instanceof Error && error.message.includes("NOSCRIPT")) {
      return true;
    }
    const [cached] = await this.redis.exec<Array<number>>([
      "SCRIPT",
      "EXISTS",
      sha,
    ]);
    return Number(cached) !== 1;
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
