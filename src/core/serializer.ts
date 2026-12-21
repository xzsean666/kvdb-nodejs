// Canonical JSON (de)serialization (docs/ARCHITECTURE.md KD-3).
//
// Values are stored as canonical text JSON: object keys are sorted so identical
// values always produce identical text. That determinism is what makes query
// cache keys and decorator keys stable (see decorators/cache-key.ts).
//
// This is the single layer that turns values into storage text and back. It
// rejects values JSON cannot represent (cycles, NaN/Infinity) with an explicit
// KvdbSerializationError rather than producing silently-wrong output.

import type { JsonValue } from "../types/json.js";
import { KvdbSerializationError } from "./errors.js";

const MAX_SERIALIZE_DEPTH = 64;
const DANGEROUS_PROTO_KEYS = new Set(["__proto__", "constructor", "prototype"]);

function secureReviver(key: string, value: unknown): unknown {
  if (DANGEROUS_PROTO_KEYS.has(key)) {
    return undefined;
  }
  return value;
}

export interface SerializeOptions {
  /**
   * Sort object keys recursively (deterministic JSON output for hash stability).
   * @default true
   */
  canonical?: boolean;
}

/**
 * Serialize a value to canonical JSON text.
 * - Object keys are sorted when `canonical: true` (deterministic output).
 * - `undefined` object properties are dropped (JSON semantics).
 * - Cycles, functions, symbols, and non-finite numbers throw.
 * - Max nesting depth is guarded against stack overflows.
 */
export function serialize(value: unknown, options?: SerializeOptions): string {
  const canonical = options?.canonical ?? true;
  return canonicalize(value, new WeakSet(), [], canonical);
}

/**
 * Fast-path serialization without recursive key sorting.
 * Preserves depth guard, cycle rejection, prototype filtering, and NaN protection.
 */
export function serializeFast(value: unknown): string {
  return canonicalize(value, new WeakSet(), [], false);
}

/** Parse canonical JSON text back into a value with prototype pollution protection. */
export function deserialize<T = JsonValue>(text: string): T {
  try {
    if (
      !text.includes("__proto__") &&
      !text.includes("constructor") &&
      !text.includes("prototype") &&
      !text.includes("\\u")
    ) {
      return JSON.parse(text) as T;
    }
    return JSON.parse(text, secureReviver) as T;
  } catch (cause) {
    throw new KvdbSerializationError("Failed to parse stored JSON", { cause });
  }
}

/**
 * Stable string form of an arbitrary value, used for cache/query keys.
 * Same rules as `serialize`, but tolerant of `undefined` at the top level
 * (encoded as the literal "undefined") so it can key method arguments.
 */
export function stableStringify(value: unknown): string {
  if (value === undefined) return "undefined";
  return canonicalize(value, new WeakSet(), [], true);
}

function formatPath(pathStack: (string | number)[]): string {
  let str = "$";
  for (const seg of pathStack) {
    str += typeof seg === "number" ? `[${seg}]` : `.${seg}`;
  }
  return str;
}

function isDisallowedBuiltin(object: object): boolean {
  return (
    object instanceof Map ||
    object instanceof Set ||
    object instanceof RegExp ||
    object instanceof Error ||
    object instanceof WeakMap ||
    object instanceof WeakSet ||
    object instanceof Promise ||
    object instanceof ArrayBuffer ||
    (typeof SharedArrayBuffer !== "undefined" && object instanceof SharedArrayBuffer) ||
    ArrayBuffer.isView(object)
  );
}

function canonicalize(
  value: unknown,
  seen: WeakSet<object>,
  pathStack: (string | number)[],
  canonical = true,
): string {
  if (pathStack.length > MAX_SERIALIZE_DEPTH) {
    throw new KvdbSerializationError(`Maximum JSON depth of ${MAX_SERIALIZE_DEPTH} exceeded at ${formatPath(pathStack)}`);
  }
  if (value === undefined) {
    throw new KvdbSerializationError(`undefined is not JSON-serializable at ${formatPath(pathStack)}`);
  }
  if (value === null) return "null";

  const valueType = typeof value;

  if (valueType === "string") return JSON.stringify(value);
  if (valueType === "boolean") return value ? "true" : "false";
  if (valueType === "number") {
    if (!Number.isFinite(value as number)) {
      throw new KvdbSerializationError(
        `Non-finite number is not JSON-serializable at ${formatPath(pathStack)}`,
      );
    }
    return JSON.stringify(value);
  }
  if (valueType === "bigint") {
    throw new KvdbSerializationError(`BigInt is not JSON-serializable at ${formatPath(pathStack)}`);
  }
  if (valueType === "function" || valueType === "symbol") {
    throw new KvdbSerializationError(
      `${valueType} is not JSON-serializable at ${formatPath(pathStack)}`,
    );
  }

  // Objects and arrays.
  const object = value as object;
  if (seen.has(object)) {
    throw new KvdbSerializationError(`Circular reference detected at ${formatPath(pathStack)}`);
  }
  seen.add(object);
  try {
    if (Array.isArray(object)) {
      let arrayStr = "[";
      for (let i = 0; i < object.length; i++) {
        if (i > 0) arrayStr += ",";
        const item = object[i];
        if (item === undefined) {
          arrayStr += "null";
        } else {
          pathStack.push(i);
          const serializedItem = resolveSerializableProperty(item, seen, pathStack, canonical);
          arrayStr += serializedItem ?? "null";
          pathStack.pop();
        }
      }
      return `${arrayStr}]`;
    }

    // Handle boxed primitives consistently with JSON.stringify
    if (object instanceof Number) {
      return canonicalize(object.valueOf(), seen, pathStack, canonical);
    }
    if (object instanceof Boolean) {
      return canonicalize(object.valueOf(), seen, pathStack, canonical);
    }
    if (object instanceof String) {
      return canonicalize(object.valueOf(), seen, pathStack, canonical);
    }

    // Reject non-JSON built-in objects (including Buffer and TypedArrays) that would
    // otherwise silently collapse to "{}" or lose binary type fidelity when stored as JSON text.
    if (isDisallowedBuiltin(object)) {
      const typeName = object.constructor?.name || "NonPlainObject";
      throw new KvdbSerializationError(
        `${typeName} is not JSON-serializable at ${formatPath(pathStack)}; convert it to a JSON value first`,
      );
    }

    // Respect a custom toJSON (Date, etc.) for plain/custom objects.
    const maybeToJson = (object as { toJSON?: () => unknown }).toJSON;
    if (typeof maybeToJson === "function") {
      pathStack.push("toJSON()");
      try {
        const jsonVal = maybeToJson.call(object);
        if (jsonVal === undefined) {
          throw new KvdbSerializationError(
            `toJSON() returned undefined at ${formatPath(pathStack)}`,
          );
        }
        return canonicalize(jsonVal, seen, pathStack, canonical);
      } finally {
        pathStack.pop();
      }
    }

    const keys = Object.keys(object as Record<string, unknown>);
    if (canonical) {
      keys.sort();
    }
    let objStr = "{";
    let first = true;
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i]!;
      if (DANGEROUS_PROTO_KEYS.has(k)) continue;
      const propertyValue = (object as Record<string, unknown>)[k];
      if (propertyValue !== undefined) {
        pathStack.push(k);
        const serializedProp = resolveSerializableProperty(propertyValue, seen, pathStack, canonical);
        pathStack.pop();
        if (serializedProp === undefined) continue;
        if (!first) objStr += ",";
        objStr += `${JSON.stringify(k)}:${serializedProp}`;
        first = false;
      }
    }
    return `${objStr}}`;
  } finally {
    seen.delete(object);
  }
}

function resolveSerializableProperty(
  value: unknown,
  seen: WeakSet<object>,
  pathStack: (string | number)[],
  canonical: boolean,
): string | undefined {
  if (typeof value === "object" && value !== null && !Array.isArray(value)) {
    if (isDisallowedBuiltin(value)) {
      const typeName = value.constructor?.name || "NonPlainObject";
      throw new KvdbSerializationError(
        `${typeName} is not JSON-serializable at ${formatPath(pathStack)}; convert it to a JSON value first`,
      );
    }
    const maybeToJson = (value as { toJSON?: () => unknown }).toJSON;
    if (typeof maybeToJson === "function") {
      if (seen.has(value)) {
        throw new KvdbSerializationError(`Circular reference detected at ${formatPath(pathStack)}`);
      }
      seen.add(value);
      pathStack.push("toJSON()");
      try {
        const jsonVal = maybeToJson.call(value);
        if (jsonVal === undefined) return undefined;
        return canonicalize(jsonVal, seen, pathStack, canonical);
      } finally {
        pathStack.pop();
        seen.delete(value);
      }
    }
  }
  return canonicalize(value, seen, pathStack, canonical);
}

