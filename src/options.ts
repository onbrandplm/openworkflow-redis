/** Named priority weights. Higher is claimed first. */
export const RunPriority = {
  Immediate: 1000,
  Urgent: 500,
  Highest: 300,
  High: 200,
  Normal: 100,
  Low: 50,
  Lowest: 10,
} as const;

/** A priority: one of the names in `RunPriority`, or a whole number. */
export type Priority = keyof typeof RunPriority | number;

/** Milliseconds, or a duration string such as `"5s"`, `"2 hours"`, `"1d"`. */
export type Duration = number | string;

/** Which existing runs count as a duplicate of a new one with the same key. */
export const IdempotencyScope = {
  All: "all",
  Active: "active",
  Pending: "pending",
  Completed: "completed",
} as const;
export type IdempotencyScope =
  (typeof IdempotencyScope)[keyof typeof IdempotencyScope];

/** What happens to an existing run that counts as a duplicate. */
export const IdempotencyStrategy = {
  ReturnExisting: "returnExisting",
  UpdatePending: "updatePending",
  CancelAndReplace: "cancelAndReplace",
  Supersede: "supersede",
} as const;
export type IdempotencyStrategy =
  (typeof IdempotencyStrategy)[keyof typeof IdempotencyStrategy];

/** Rules for runs created with an idempotency key. */
export interface IdempotencyConfig {
  /** Which existing runs count as duplicates. Default `"all"`. */
  scope?: IdempotencyScope;
  /** How long a finished run still counts, from when it finished. Default `"24h"`. */
  ttl?: Duration;
  /** How a duplicate is handled. Default `"returnExisting"`. */
  strategy?: IdempotencyStrategy;
}

/** How waiting runs gain priority. */
export interface AgingConfig {
  /** Priority points gained per second of waiting. Default 0: off. */
  rate?: number;
  /** The most aging or `maxAge` raises a run to. Default `"Highest"`. */
  maxPriority?: Priority;
}

/** Settings for the runs of one workflow. */
export interface WorkflowConfig {
  /** Default `"Normal"`. */
  priority?: Priority;
  /** Longest wait before a run is raised to `aging.maxPriority`. */
  maxAge?: Duration;
  idempotency?: IdempotencyConfig;
}

/** The options `RunRules` reads. */
export interface RunRulesOptions {
  aging?: AgingConfig;
  idempotency?: IdempotencyConfig;
  /** Settings by workflow name. */
  workflows?: Record<string, WorkflowConfig>;
}

/** What the create script needs to know about one workflow's runs. */
export interface ResolvedRunRules {
  priority: number;
  maxAgeMs?: number;
  /** Absent when no `idempotency` option applies: OpenWorkflow's own rule. */
  idem?: {
    ttlMs: number;
    scope: IdempotencyScope;
    strategy: IdempotencyStrategy;
  };
}

const MAX_PRIORITY = 1_000_000;

const SECOND = 1000;
const MINUTE = 60 * SECOND;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
// average Gregorian year, as OpenWorkflow's durations use
const YEAR = 365.25 * DAY;

const UNITS: Record<string, number> = {
  ...unit(1, "milliseconds", "millisecond", "msecs", "msec", "ms"),
  ...unit(SECOND, "seconds", "second", "secs", "sec", "s"),
  ...unit(MINUTE, "minutes", "minute", "mins", "min", "m"),
  ...unit(HOUR, "hours", "hour", "hrs", "hr", "h"),
  ...unit(DAY, "days", "day", "d"),
  ...unit(7 * DAY, "weeks", "week", "w"),
  ...unit(YEAR / 12, "months", "month", "mo"),
  ...unit(YEAR, "years", "year", "yrs", "yr", "y"),
};

/**
 * @param ms - Length of the unit
 * @param names - Its spellings
 * @returns Entries for the unit table
 */
function unit(ms: number, ...names: Array<string>): Record<string, number> {
  return Object.fromEntries(names.map((name) => [name, ms]));
}

/**
 * Read a duration.
 * @param value - Milliseconds, or a string in OpenWorkflow's duration format
 * @param name - Option name, for the error
 * @returns Milliseconds
 */
export function toMilliseconds(value: Duration, name: string): number {
  let ms = Number.NaN;
  if (typeof value === "number") {
    ms = value;
  } else {
    const match = /^(-?\d+(?:\.\d+)?)\s*([a-z]*)$/i.exec(value.trim());
    const factor = match ? UNITS[match[2]?.toLowerCase() || "ms"] : undefined;
    if (match && factor !== undefined) ms = Number(match[1]) * factor;
  }
  if (!Number.isFinite(ms) || ms < 0) {
    throw new RangeError(
      `${name} must be a non-negative number of milliseconds or a duration such as "5s" or "2h", got ${JSON.stringify(value)}`,
    );
  }
  return ms;
}

/**
 * Read a priority.
 * @param value - Name from `RunPriority`, or a whole number
 * @param name - Option name, for the error
 * @returns Weight
 */
export function toPriority(value: Priority, name: string): number {
  const weight =
    typeof value === "string"
      ? (RunPriority as Record<string, number | undefined>)[value]
      : value;
  if (
    weight === undefined ||
    !Number.isInteger(weight) ||
    weight < 0 ||
    weight > MAX_PRIORITY
  ) {
    throw new RangeError(
      `${name} must be one of ${Object.keys(RunPriority).join(", ")} or a whole number from 0 to ${String(MAX_PRIORITY)}, got ${JSON.stringify(value)}`,
    );
  }
  return weight;
}

/**
 * Check a value against the values of a const object.
 * @param value - Value given
 * @param allowed - The const object
 * @param name - Option name, for the error
 * @returns The value
 */
function oneOf<T extends string>(
  value: T,
  allowed: Record<string, T>,
  name: string,
): T {
  const values = Object.values(allowed);
  if (!values.includes(value)) {
    throw new RangeError(
      `${name} must be one of ${values.join(", ")}, got ${JSON.stringify(value)}`,
    );
  }
  return value;
}

/** Priority, aging and idempotency settings, validated and resolved per workflow. */
export class RunRules {
  /** Aging as the claim script takes it. */
  readonly aging: { rate: number; max: number };
  private readonly fallback: ResolvedRunRules;
  private readonly workflows = new Map<string, ResolvedRunRules>();

  /**
   * @param options - Backend options
   */
  constructor(options: RunRulesOptions) {
    const rate = options.aging?.rate ?? 0;
    if (!Number.isFinite(rate) || rate < 0) {
      throw new RangeError("aging.rate must be a non-negative number");
    }
    this.aging = {
      rate,
      max: toPriority(
        options.aging?.maxPriority ?? "Highest",
        "aging.maxPriority",
      ),
    };
    this.fallback = RunRules.resolve({}, options.idempotency, "");
    for (const [name, config] of Object.entries(options.workflows ?? {})) {
      this.workflows.set(
        name,
        RunRules.resolve(config, options.idempotency, `workflows.${name}.`),
      );
    }
  }

  /**
   * @param workflowName - Workflow name
   * @returns The rules for that workflow's runs
   */
  for(workflowName: string): ResolvedRunRules {
    return this.workflows.get(workflowName) ?? this.fallback;
  }

  private static resolve(
    config: WorkflowConfig,
    root: IdempotencyConfig | undefined,
    path: string,
  ): ResolvedRunRules {
    const priority = {
      priority: toPriority(config.priority ?? "Normal", `${path}priority`),
      ...(config.maxAge === undefined
        ? {}
        : { maxAgeMs: toMilliseconds(config.maxAge, `${path}maxAge`) }),
    };
    // these rules apply only where they were asked for
    if (!root && !config.idempotency) return priority;
    const idem = { ...root, ...config.idempotency };
    const at = `${path}idempotency.`;
    const ttlMs = toMilliseconds(idem.ttl ?? "24h", `${at}ttl`);
    if (ttlMs < 1) throw new RangeError(`${at}ttl must be at least 1 ms`);
    return {
      ...priority,
      idem: {
        ttlMs: Math.ceil(ttlMs),
        scope: oneOf(idem.scope ?? "all", IdempotencyScope, `${at}scope`),
        strategy: oneOf(
          idem.strategy ?? "returnExisting",
          IdempotencyStrategy,
          `${at}strategy`,
        ),
      },
    };
  }
}
