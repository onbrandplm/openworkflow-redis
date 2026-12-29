/** A plain Redis command: name followed by its arguments. */
export type RedisCommand = [string, ...Array<string | number>];

/** Wait for a wake-up heard since listening began, or for the timeout. */
export type WakeWait = (timeoutMs: number) => Promise<void>;

/**
 * The transport seam. Everything above it (scripts, keys, payloads,
 * retention) is shared between transports.
 */
export interface RedisExecutor {
  /** Run a script from SCRIPTS by name; resolves to the parsed JSON reply or null. */
  run(
    name: string,
    keys: Array<string>,
    args: Array<string | number>,
  ): Promise<unknown>;
  /** Run plain commands in one round trip; raw replies in order. */
  batch(commands: Array<RedisCommand>): Promise<Array<unknown>>;
  /**
   * Start listening on `channel`. Resolves, once subscribed, to a wait
   * function: it resolves when a message has arrived since this call, when
   * its timeout passes, or when the executor closes. Listening before the
   * check that precedes the wait means a message in between is not missed.
   * If the subscription is not up within `readyTimeoutMs`, the wait function
   * returned does not wait at all. Absent when the transport cannot wait.
   */
  listenForWake?(
    channel: string,
    readyTimeoutMs: number,
  ): Promise<WakeWait | null>;
  /** Release anything the executor opened itself; never the caller's client. */
  close(): Promise<void>;
}
