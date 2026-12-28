import type { Cluster, Redis } from "ioredis";

import type { RedisCommand, RedisExecutor } from "../executor.js";
import { SCRIPTS } from "../scripts/index.js";

type ScriptCommand = (...args: Array<string | number>) => Promise<unknown>;

/** Runs scripts and commands over an ioredis (TCP) client. */
export class IoredisExecutor implements RedisExecutor {
  private readonly redis: Redis | Cluster;

  constructor(redis: Redis | Cluster) {
    this.redis = redis;
    for (const [name, script] of Object.entries(SCRIPTS)) {
      // defineCommand sends EVALSHA and falls back to EVAL on NOSCRIPT
      redis.defineCommand(name, script);
    }
  }

  async run(
    name: string,
    keys: Array<string>,
    args: Array<string | number>,
  ): Promise<unknown> {
    // safety: defineCommand in the constructor added this method to the client.
    const command = (this.redis as unknown as Record<string, ScriptCommand>)[
      name
    ];
    if (!command) throw new Error(`Unknown script ${name}`);
    const reply = await command.call(this.redis, ...keys, ...args);
    return typeof reply === "string" ? (JSON.parse(reply) as unknown) : null;
  }

  async batch(commands: Array<RedisCommand>): Promise<Array<unknown>> {
    return await Promise.all(
      commands.map(([name, ...args]) => this.redis.call(name, ...args)),
    );
  }

  async close(): Promise<void> {
    // the caller owns the client
  }
}
