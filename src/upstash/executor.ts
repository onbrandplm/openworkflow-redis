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
    let reply: unknown;
    try {
      reply = await this.redis.evalsha(sha, keys, textArgs);
    } catch {
      // The script may not be cached on the server (first use, restart,
      // SCRIPT FLUSH). Servers word that error differently, so ask instead
      // of matching the message. If it is missing, send the source. If it is
      // there, either another call loaded it in the meantime or the script
      // itself failed: run it once more and let that outcome stand. Scripts
      // check everything before their first write, so a failing one fails
      // the same way again without changing anything.
      reply = (await this.isCached(sha))
        ? await this.redis.evalsha(sha, keys, textArgs)
        : await this.redis.eval(script.lua, keys, textArgs);
    }
    // the client deserializes replies unless told not to; accept both
    return typeof reply === "string"
      ? (JSON.parse(reply) as unknown)
      : (reply ?? null);
  }

  private async isCached(sha: string): Promise<boolean> {
    const [cached] = await this.redis.exec<Array<number>>([
      "SCRIPT",
      "EXISTS",
      sha,
    ]);
    return Number(cached) === 1;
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
