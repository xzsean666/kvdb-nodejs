// Table mutation helpers: patch merging, cloning, TTL conversion, and key checks.

import type { JsonValue } from "../types/json.js";
import { KvdbError, KvdbQueryError } from "./errors.js";
import { serializeFast, deserialize } from "./serializer.js";

export interface SetOptions<Columns = Record<string, unknown>> {
  ttlMs?: number;
  /** Compatibility alias for `keys` (prefer `keys` in new code). */
  columns?: Partial<Columns> | Record<string, unknown>;
  keys?: Partial<Columns> | Record<string, unknown>;
  /** Skip populating point cache for large/ephemeral entries (e.g. blob chunks). */
  skipCache?: boolean;
  /**
   * Automatically extract declared secondary keys from `value` when omitted from `options.keys`.
   * Default: `true` on Schema Tables. Set `false` to disable automatic sync per call.
   */
  autoSyncKeys?: boolean;
}

export interface InsertOptions<Columns = Record<string, unknown>> extends SetOptions<Columns> {
  /** Explicit primary key; if omitted, extracted from `value[primaryKey]` or auto-generated (UUID). */
  key?: string | number;
}

export interface UpdateOptions<Columns = Record<string, unknown>, Value = unknown>
  extends SetOptions<Columns> {
  /**
   * If true, inserts a new record with default/patch if the key does not exist.
   */
  upsert?: boolean;
  /**
   * Base value used when upserting a non-existent key.
   */
  default?: Value | (() => Value);
}

/**
 * The change applied by {@link Table.update}. Either a partial object that is
 * shallow-merged into the stored value, or a function that receives the current
 * value and returns the next one (for nested or computed edits).
 */
export type UpdatePatch<Value> = Partial<Value> | ((current: Value) => Value);

/** Apply an {@link UpdatePatch} to the current value. */
export function applyPatch<Value>(current: Value, patch: UpdatePatch<Value>): Value {
  if (typeof patch === "function") {
    return (patch as (current: Value) => Value)(current);
  }
  const base = current !== undefined ? current : ({} as Value);
  if (!isPlainObject(base) || !isPlainObject(patch)) {
    throw new KvdbError(
      "QUERY",
      "An object patch requires both the stored value and the patch to be plain " +
        "objects; use the function form `(current) => next` for other shapes",
    );
  }
  const safePatch: Record<string, unknown> = {};
  for (const k of Object.keys(patch as Record<string, unknown>)) {
    if (k === "__proto__" || k === "constructor" || k === "prototype") continue;
    safePatch[k] = (patch as Record<string, unknown>)[k];
  }
  return { ...base, ...safePatch } as Value;
}

export function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** Remaining TTL (relative ms) from an absolute expiry, or `undefined` if none. */
export function ttlFromExpiry(expiresAt?: number): number | undefined {
  if (expiresAt === undefined) return undefined;
  const remaining = expiresAt - Date.now();
  return remaining > 0 ? remaining : 0;
}

export function safeClone<T>(val: T): T {
  if (val === null || typeof val !== "object") return val;
  if (typeof globalThis.structuredClone === "function") {
    try {
      return globalThis.structuredClone(val);
    } catch {
      // Fallback for non-cloneable objects
    }
  }
  return deserialize<T>(serializeFast(val as JsonValue));
}

export function assertPrimitiveKey(key: unknown): void {
  if (typeof key !== "string" && (typeof key !== "number" || !Number.isFinite(key))) {
    throw new KvdbQueryError(
      `Invalid key type: expected string or finite number, got ${typeof key}`,
    );
  }
}
