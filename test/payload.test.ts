import { describe, expect, test } from "vitest";

import {
  decodePayload,
  encodeError,
  encodePayload,
  PayloadTooLargeError,
} from "../src/payload.js";

const bytes = (value: string): number => Buffer.byteLength(value, "utf8");

describe("encodePayload", () => {
  test("stores a value exactly at the limit inline", () => {
    const value = "x".repeat(98); // JSON adds two quotes: 100 bytes
    const encoded = encodePayload("input", value, {
      maxPayloadBytes: 100,
      policy: "error",
      replayAllowed: false,
    });
    expect(encoded).toEqual({ kind: "inline", value: JSON.stringify(value) });
  });

  test("throws PayloadTooLargeError one byte over the limit", () => {
    const value = "x".repeat(99);
    let thrown: unknown;
    try {
      encodePayload("input", value, {
        maxPayloadBytes: 100,
        policy: "error",
        replayAllowed: false,
      });
    } catch (error) {
      thrown = error;
    }
    expect(thrown).toBeInstanceOf(PayloadTooLargeError);
    expect(thrown).toMatchObject({
      name: "PayloadTooLargeError",
      field: "input",
      sizeBytes: 101,
      maxPayloadBytes: 100,
      message: 'Payload "input" is 101 bytes, over the 100 byte limit',
    });
  });

  test("measures bytes, not characters", () => {
    // 50 two-byte characters plus quotes: 102 bytes, 52 characters
    expect(() =>
      encodePayload("input", "é".repeat(50), {
        maxPayloadBytes: 100,
        policy: "error",
        replayAllowed: false,
      }),
    ).toThrow(PayloadTooLargeError);
  });

  test("chunks an oversized value into parts within the limit that round-trip", () => {
    const value = { text: `${"é".repeat(40)}😀${"日本".repeat(10)}`, n: 1 };
    const encoded = encodePayload("output", value, {
      maxPayloadBytes: 16,
      policy: "chunk",
      replayAllowed: false,
    });
    expect(encoded.kind).toBe("chunks");
    if (encoded.kind !== "chunks") return;
    expect(encoded.parts.length).toBeGreaterThan(1);
    for (const part of encoded.parts) {
      expect(bytes(part)).toBeLessThanOrEqual(16);
      // each part survives a JSON transport on its own
      expect(JSON.parse(JSON.stringify(part))).toBe(part);
      expect(part.isWellFormed()).toBe(true);
    }
    expect(decodePayload(null, encoded.parts)).toEqual(value);
  });

  test("replay is only allowed where the caller says so", () => {
    const options = { maxPayloadBytes: 10, policy: "replay" as const };
    const value = "x".repeat(50);
    expect(
      encodePayload("output", value, { ...options, replayAllowed: true }),
    ).toEqual({ kind: "replay" });
    expect(() =>
      encodePayload("input", value, { ...options, replayAllowed: false }),
    ).toThrow(PayloadTooLargeError);
  });

  test("encodes null inline", () => {
    expect(
      encodePayload("input", null, {
        maxPayloadBytes: 10,
        policy: "error",
        replayAllowed: false,
      }),
    ).toEqual({ kind: "inline", value: "null" });
  });

  test("rejects a limit too small to hold one character", () => {
    expect(() =>
      encodePayload("input", "abcdefgh", {
        maxPayloadBytes: 4,
        policy: "chunk",
        replayAllowed: false,
      }),
    ).toThrow(RangeError);
  });
});

describe("decodePayload", () => {
  test("decodes an inline value", () => {
    expect(decodePayload('{"a":1}', null)).toEqual({ a: 1 });
  });

  test("decodes an absent value as null", () => {
    expect(decodePayload(null, null)).toBeNull();
  });
});

describe("encodeError", () => {
  test("keeps an error under the limit as it is", () => {
    const error = { name: "Error", message: "boom", stack: "at x" };
    expect(JSON.parse(encodeError(error, 512))).toEqual(error);
  });

  test("drops the stack first", () => {
    const error = {
      name: "TypeError",
      message: "boom",
      stack: "s".repeat(10_000),
    };
    const encoded = encodeError(error, 512);
    expect(bytes(encoded)).toBeLessThanOrEqual(512);
    expect(JSON.parse(encoded)).toEqual({ name: "TypeError", message: "boom" });
  });

  test("cuts the message when dropping the stack is not enough", () => {
    const error = { name: "Error", message: "é".repeat(5000) };
    const encoded = encodeError(error, 512);
    expect(bytes(encoded)).toBeLessThanOrEqual(512);
    const parsed = JSON.parse(encoded) as { name: string; message: string };
    expect(parsed.name).toBe("Error");
    expect(parsed.message.endsWith("… [truncated]")).toBe(true);
    expect(parsed.message.startsWith("ééé")).toBe(true);
  });

  test("drops extra fields when they alone are over the limit", () => {
    const error = { name: "Error", message: "boom", cause: "c".repeat(5000) };
    const encoded = encodeError(error, 512);
    expect(bytes(encoded)).toBeLessThanOrEqual(512);
    expect(JSON.parse(encoded)).toEqual({ name: "Error", message: "boom" });
  });
});
