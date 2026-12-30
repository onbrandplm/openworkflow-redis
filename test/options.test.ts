import { describe, expect, test } from "vitest";

import {
  RunPriority,
  RunRules,
  toMilliseconds,
  toPriority,
} from "../src/options.js";

describe("toMilliseconds", () => {
  test.each([
    [1500, 1500],
    ["100ms", 100],
    ["1.5s", 1500],
    ["2 mins", 120_000],
    ["1H", 3_600_000],
    ["1d", 86_400_000],
    ["2w", 1_209_600_000],
    ["1mo", 2_629_800_000],
    ["1y", 31_557_600_000],
    ["250", 250],
  ])("%s is %d ms", (value, expected) => {
    expect(toMilliseconds(value, "maxAge")).toBe(expected);
  });

  test.each([-1, Number.NaN, "soon", "5 parsecs", ""])(
    "%s is rejected",
    (value) => {
      expect(() => toMilliseconds(value, "maxAge")).toThrow(/maxAge/);
    },
  );
});

describe("toPriority", () => {
  test("takes a name or a whole number", () => {
    expect(toPriority("Urgent", "priority")).toBe(500);
    expect(toPriority(RunPriority.Low, "priority")).toBe(50);
    expect(toPriority(0, "priority")).toBe(0);
  });

  test.each([-1, 1.5, 1_000_001, "urgent"])("%s is rejected", (value) => {
    // safety: deliberately invalid input.
    expect(() => toPriority(value as number, "priority")).toThrow(/priority/);
  });
});

describe("RunRules", () => {
  test("defaults: Normal, no aging, and OpenWorkflow's own idempotency", () => {
    const rules = new RunRules({});
    expect(rules.aging).toEqual({ rate: 0, max: 300 });
    expect(rules.for("anything")).toEqual({ priority: 100 });
  });

  test("an empty idempotency option turns the rules on with their defaults", () => {
    expect(new RunRules({ idempotency: {} }).for("anything").idem).toEqual({
      ttlMs: 86_400_000,
      scope: "all",
      strategy: "returnExisting",
    });
    expect(
      new RunRules({ workflows: { w: { idempotency: {} } } }).for("other").idem,
    ).toBeUndefined();
  });

  test("a partial aging config keeps the other default", () => {
    expect(new RunRules({ aging: { rate: 2 } }).aging).toEqual({
      rate: 2,
      max: 300,
    });
    expect(new RunRules({ aging: { maxPriority: "Urgent" } }).aging).toEqual({
      rate: 0,
      max: 500,
    });
  });

  test("a workflow overrides the root idempotency field by field", () => {
    const rules = new RunRules({
      idempotency: { ttl: 5000, scope: "active" },
      workflows: {
        report: {
          priority: "High",
          maxAge: "2s",
          idempotency: { ttl: "1h", strategy: "supersede" },
        },
      },
    });
    expect(rules.for("report")).toEqual({
      priority: 200,
      maxAgeMs: 2000,
      idem: { ttlMs: 3_600_000, scope: "active", strategy: "supersede" },
    });
    expect(rules.for("other").idem).toEqual({
      ttlMs: 5000,
      scope: "active",
      strategy: "returnExisting",
    });
  });

  test("invalid settings are rejected at construction", () => {
    expect(() => new RunRules({ aging: { rate: -1 } })).toThrow(/aging.rate/);
    expect(
      // safety: deliberately invalid input.
      () => new RunRules({ idempotency: { scope: "some" as "all" } }),
    ).toThrow(/scope/);
    expect(
      () =>
        new RunRules({
          // safety: deliberately invalid input.
          workflows: {
            w: { idempotency: { strategy: "drop" as "supersede" } },
          },
        }),
    ).toThrow(/strategy/);
    expect(() => new RunRules({ idempotency: { ttl: 0 } })).toThrow(/ttl/);
  });
});
