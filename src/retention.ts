import type { KeepRuns } from "./backend.js";

/** Retention of one kind of finished run. `age` is in seconds. */
export interface Keep {
  age: number | null;
  count: number | null;
}

function bound(value: number | undefined, name: string): number | null {
  if (value === undefined) return null;
  if (!Number.isFinite(value) || value < 0) {
    throw new RangeError(`${name} must be a non-negative number`);
  }
  return value;
}

/**
 * Normalize a BullMQ-style keep option.
 * @param option - `true` removes at once, a number keeps that many, an object
 * bounds age (seconds) and count; `false` or undefined keeps everything
 * @returns Bounds, or null to keep everything
 * @throws {RangeError} On a negative, fractional-count or non-finite bound
 */
export function normalizeKeep(option: KeepRuns | undefined): Keep | null {
  if (option === undefined || option === false) return null;
  if (option === true) return { age: null, count: 0 };
  if (typeof option === "number") {
    if (!Number.isInteger(option)) {
      throw new RangeError("a keep count must be a non-negative integer");
    }
    return { age: null, count: bound(option, "a keep count") };
  }
  const keep = {
    age: bound(option.age, "age"),
    count: bound(option.count, "count"),
  };
  if (keep.count !== null && !Number.isInteger(keep.count)) {
    throw new RangeError("count must be a non-negative integer");
  }
  return keep.age === null && keep.count === null ? null : keep;
}
