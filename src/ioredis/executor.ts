import type { Cluster, Redis } from "ioredis";

import type { RedisCommand, RedisExecutor, WakeWait } from "../executor.js";
import { SCRIPTS } from "../scripts/index.js";

type ScriptCommand = (...args: Array<string | number>) => Promise<unknown>;

/** Runs scripts and commands over an ioredis (TCP) client. */
export class IoredisExecutor implements RedisExecutor {
  private readonly redis: Redis | Cluster;
  /** Connection for wake-up messages; opened on first use, owned by this executor. */
  private subscriber: Redis | Cluster | null = null;
  private readonly subscriptions = new Map<string, Promise<boolean>>();
  /** Messages heard per channel. */
  private readonly heard = new Map<string, number>();
  private readonly waiters = new Map<string, Set<() => void>>();
  private closed = false;
  /** Channels whose subscription is confirmed. */
  private readonly ready = new Set<string>();
  /** Listens still waiting for a subscription, to release on close. */
  private readonly onClose = new Set<() => void>();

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

  private get keyPrefix(): string {
    return this.redis.options.keyPrefix ?? "";
  }

  async listenForWake(
    channel: string,
    readyTimeoutMs: number,
  ): Promise<WakeWait | null> {
    if (this.closed) return null;
    if (!this.subscriber) {
      this.subscriber = this.redis.duplicate();
      // Scripts publish on a channel built from KEYS[1], which carries the
      // client's keyPrefix; ioredis does not add it to channel names.
      const prefix = this.keyPrefix;
      this.subscriber.on("message", (prefixed: string) => {
        const from = prefixed.startsWith(prefix)
          ? prefixed.slice(prefix.length)
          : prefixed;
        this.heard.set(from, (this.heard.get(from) ?? 0) + 1);
        this.release(from);
      });
      // connection errors surface through the subscription below; without a
      // listener ioredis prints each one
      this.subscriber.on("error", ignore);
    }
    // once a subscription is confirmed there is nothing to wait for, and no
    // timer or listener is created per claim
    if (!this.ready.has(channel)) {
      let subscribed = this.subscriptions.get(channel);
      if (!subscribed) {
        subscribed = this.subscriber.subscribe(this.keyPrefix + channel).then(
          () => {
            if (!this.closed) this.ready.add(channel);
            return true;
          },
          () => {
            this.subscriptions.delete(channel);
            return false;
          },
        );
        this.subscriptions.set(channel, subscribed);
      }
      // never hold a claim on a connection that is not ready: without a
      // subscription the caller simply polls
      const pending = subscribed;
      const isReady = await new Promise<boolean>((resolve) => {
        const finish = (value: boolean): void => {
          clearTimeout(timer);
          this.onClose.delete(closed);
          resolve(value);
        };
        const closed = (): void => {
          finish(false);
        };
        const timer = setTimeout(finish, readyTimeoutMs, false);
        timer.unref();
        this.onClose.add(closed);
        void pending.then(finish);
      });
      if (!isReady) return null;
    }
    if (this.closed) return null;

    const heardBefore = this.heard.get(channel) ?? 0;
    return (timeoutMs) =>
      new Promise((resolve) => {
        if (this.closed || (this.heard.get(channel) ?? 0) > heardBefore) {
          resolve();
          return;
        }
        const waiters = this.waiters.get(channel) ?? new Set();
        this.waiters.set(channel, waiters);
        const done = (): void => {
          clearTimeout(timer);
          waiters.delete(done);
          resolve();
        };
        const timer = setTimeout(done, timeoutMs);
        waiters.add(done);
      });
  }

  private release(channel: string): void {
    for (const done of this.waiters.get(channel) ?? []) done();
  }

  async close(): Promise<void> {
    this.closed = true;
    for (const closed of this.onClose) closed();
    this.ready.clear();
    for (const channel of this.waiters.keys()) this.release(channel);
    const subscriber = this.subscriber;
    this.subscriber = null;
    this.subscriptions.clear();
    // only the connection this executor opened; the caller owns the client.
    // disconnect() does not wait on a connection that never came up
    subscriber?.disconnect();
  }
}

function ignore(): void {
  // handled elsewhere
}
