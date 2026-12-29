import type { JsonValue, SerializedError } from "openworkflow/backend";

/** Hash field value marking a payload stored as `<n>` chunk parts. */
export const CHUNK_MARKER_PREFIX = "@chunks:";
/** Hash field value marking a step output that was not stored. */
export const REPLAY_MARKER = "@replay";
/**
 * First character of every chunk part. It keeps a part from ever being valid
 * JSON, so a client that deserializes replies cannot change it.
 */
const PART_PREFIX = "~";
const TRUNCATED_SUFFIX = "… [truncated]";

/** Longest error name kept when an error has to be truncated. */
const MAX_ERROR_NAME_LENGTH = 64;

function clip(text: string, length: number): string {
  const characters = [...text];
  return characters.length <= length
    ? text
    : `${characters.slice(0, length).join("")}…`;
}

/** Thrown when a payload is over `maxPayloadBytes` and the policy rejects it. */
export class PayloadTooLargeError extends Error {
  override readonly name = "PayloadTooLargeError";
  readonly field: string;
  readonly sizeBytes: number;
  readonly maxPayloadBytes: number;

  constructor(field: string, sizeBytes: number, maxPayloadBytes: number) {
    super(
      `Payload "${field}" is ${String(sizeBytes)} bytes, over the ${String(maxPayloadBytes)} byte limit`,
    );
    this.field = field;
    this.sizeBytes = sizeBytes;
    this.maxPayloadBytes = maxPayloadBytes;
  }
}

/** How a payload is stored. */
export type Encoded =
  | { kind: "inline"; value: string }
  | { kind: "chunks"; parts: Array<string> }
  | { kind: "replay" };

/** What to do with a payload over the limit. */
export type OversizedPolicy = "error" | "chunk" | "replay";

/**
 * UTF-8 byte length of a string.
 * @param value - String to measure
 * @returns Bytes
 */
export function byteLength(value: string): number {
  return Buffer.byteLength(value, "utf8");
}

/**
 * Split a string into parts, without cutting a character. A part, prefix
 * included, takes at most `maxBytes` bytes as a JSON string, which is how the
 * REST transport sends it: quotes, backslashes and control characters count
 * with their escapes.
 * @param text - String to split
 * @param maxBytes - Largest part, in bytes
 * @returns Parts, each starting with the part prefix
 * @throws {RangeError} When `maxBytes` cannot hold the prefix and one character
 */
export function splitIntoParts(text: string, maxBytes: number): Array<string> {
  // two quotes, the prefix (1 byte) and the longest escaped character (6)
  if (maxBytes < 9) {
    throw new RangeError("maxPayloadBytes must be at least 9 to chunk");
  }
  const budget = maxBytes - byteLength(JSON.stringify(PART_PREFIX));
  const parts: Array<string> = [];
  let current = "";
  let currentBytes = 0;
  for (const character of text) {
    const size = byteLength(JSON.stringify(character)) - 2;
    if (currentBytes + size > budget) {
      parts.push(PART_PREFIX + current);
      current = "";
      currentBytes = 0;
    }
    current += character;
    currentBytes += size;
  }
  parts.push(PART_PREFIX + current);
  return parts;
}

/**
 * Encode a payload for storage, applying the size policy.
 * @param field - Field name, for the error
 * @param value - Payload
 * @param opts - Limit and policy; `replayAllowed` is true only for step outputs
 * @param opts.maxPayloadBytes - Largest payload stored in one piece
 * @param opts.policy - What to do with a larger one
 * @param opts.replayAllowed - Whether the replay policy applies to this field
 * @returns How to store the payload
 * @throws {PayloadTooLargeError} When over the limit and the policy rejects it
 */
export function encodePayload(
  field: string,
  value: JsonValue | null,
  opts: {
    maxPayloadBytes: number;
    policy: OversizedPolicy;
    replayAllowed: boolean;
  },
): Encoded {
  const json = JSON.stringify(value);
  const size = byteLength(json);
  if (size <= opts.maxPayloadBytes) return { kind: "inline", value: json };
  if (opts.policy === "chunk") {
    return {
      kind: "chunks",
      parts: splitIntoParts(json, opts.maxPayloadBytes),
    };
  }
  if (opts.policy === "replay" && opts.replayAllowed) return { kind: "replay" };
  throw new PayloadTooLargeError(field, size, opts.maxPayloadBytes);
}

/**
 * Join chunk parts back into the encoded payload.
 * @param parts - Parts as stored
 * @returns The JSON text
 */
export function joinParts(parts: ReadonlyArray<string>): string {
  return parts.map((part) => part.slice(PART_PREFIX.length)).join("");
}

/**
 * Decode a stored payload.
 * @param inline - JSON text stored inline, or null
 * @param parts - Chunk parts, or null
 * @returns The payload; null when nothing was stored
 */
export function decodePayload(
  inline: string | null,
  parts: ReadonlyArray<string> | null,
): JsonValue | null {
  const json = parts ? joinParts(parts) : inline;
  if (json === null) return null;
  // safety: only JSON text written by encodePayload is stored.
  return JSON.parse(json) as JsonValue | null;
}

/**
 * Encode an error so it always fits: drop the stack, then cut the message.
 * The size is measured as a REST request carries it (see `wireLength`), so
 * quotes and backslashes count with their escapes.
 * A failure must be recordable, so this is the one payload that is truncated
 * instead of rejected.
 * @param error - Serialized error
 * @param maxPayloadBytes - Largest encoding, in bytes
 * @returns JSON text within the limit
 */
export function encodeError(
  error: Readonly<SerializedError>,
  maxPayloadBytes: number,
): string {
  const fits = (encoded: string): boolean =>
    wireLength(encoded) <= maxPayloadBytes;

  const full = JSON.stringify(error);
  if (fits(full)) return full;

  const { stack: _stack, ...withoutStack } = error;
  const slim = JSON.stringify(withoutStack);
  if (fits(slim)) return slim;

  // extra fields (cause, details) can be over the limit on their own
  const { name, message: original } = error;
  const minimal = JSON.stringify(
    name === undefined ? { message: original } : { name, message: original },
  );
  if (fits(minimal)) return minimal;

  // keep a shortened name if there is room for it, otherwise only a message
  let core: { name?: string } =
    name === undefined ? {} : { name: clip(name, MAX_ERROR_NAME_LENGTH) };
  if (!fits(JSON.stringify({ ...core, message: TRUNCATED_SUFFIX }))) core = {};

  // the longest prefix of the message that still fits
  const characters = [...original];
  const cut = (length: number): string =>
    JSON.stringify({
      ...core,
      message: characters.slice(0, length).join("") + TRUNCATED_SUFFIX,
    });
  let low = 0;
  let high = characters.length;
  while (low < high) {
    const middle = Math.ceil((low + high) / 2);
    if (fits(cut(middle))) low = middle;
    else high = middle - 1;
  }
  return cut(low);
}

/**
 * Bytes a stored text takes inside a REST request: once escaped into the
 * script argument, and again into the request body.
 * @param text - Text as stored
 * @returns Bytes on the wire
 */
export function wireLength(text: string): number {
  return byteLength(JSON.stringify(JSON.stringify(text)));
}
