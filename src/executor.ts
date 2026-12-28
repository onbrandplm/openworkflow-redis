/** A plain Redis command: name followed by its arguments. */
export type RedisCommand = [string, ...Array<string | number>];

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
  /** Resolve when `channel` gets a message or `timeoutMs` passes. Absent when the transport cannot wait. */
  waitForWake?(channel: string, timeoutMs: number): Promise<void>;
  /** Release anything the executor opened itself; never the caller's client. */
  close(): Promise<void>;
}
