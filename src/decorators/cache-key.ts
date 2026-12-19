// Cache-key generation for method decorators (docs/SPEC.md §9, KD-5).
//
// Default key = `<ClassName>.<method>(<stable args>)`. Stability comes from the
// canonical serializer (sorted object keys), so equivalent arguments always map
// to the same key. An argument may opt out of serialization by implementing
// CacheableKey — useful for large or circular objects.

import { stableStringify } from "../core/serializer.js";
import { KvdbConfigError } from "../core/errors.js";

/** An argument can supply its own cache token instead of being serialized. */
export interface CacheableKey {
  cacheKey: string;
}

const SAFE_SINGLE_CACHE_KEY = /^[A-Za-z0-9_.-]+$/;
const RESERVED_JSON_LITERALS = new Set(["null", "true", "false", "undefined"]);
const MAX_CACHE_KEY_LENGTH = 16_384;

function assertSafeCacheKeyLength(key: string): string {
  if (key.length > MAX_CACHE_KEY_LENGTH) {
    throw new KvdbConfigError(
      `Generated cache key exceeds maximum length of ${MAX_CACHE_KEY_LENGTH} characters`,
    );
  }
  return key;
}

function assertSerializableCacheArg(value: unknown, seen = new WeakSet<object>(), depth = 0): void {
  if (value === null || typeof value !== "object") return;
  if (depth > 64) return;
  if (seen.has(value)) return;
  if (Array.isArray(value)) {
    seen.add(value);
    try {
      for (const item of value) assertSerializableCacheArg(item, seen, depth + 1);
    } finally {
      seen.delete(value);
    }
    return;
  }
  if (value instanceof Number || value instanceof Boolean || value instanceof String) return;
  if (typeof (value as { toJSON?: unknown }).toJSON === "function") return;
  const proto = Object.getPrototypeOf(value);
  if (proto !== Object.prototype && proto !== null) {
    throw new KvdbConfigError(
      "Non-plain object argument cannot be safely used in default cache key; implement CacheableKey ({ cacheKey }) or toJSON(), or pass a custom cacheKey builder.",
    );
  }
  seen.add(value);
  try {
    for (const v of Object.values(value as Record<string, unknown>)) {
      assertSerializableCacheArg(v, seen, depth + 1);
    }
  } finally {
    seen.delete(value);
  }
}

const classIds = new WeakMap<object, number>();
let nextClassId = 0;

function getClassId(target: unknown): number {
  if (target === null || (typeof target !== "object" && typeof target !== "function")) {
    return 0;
  }
  let id = classIds.get(target);
  if (id === undefined) {
    id = ++nextClassId;
    classIds.set(target, id);
  }
  return id;
}

function isCacheableKey(arg: unknown): arg is CacheableKey {
  return (
    arg !== null &&
    typeof arg === "object" &&
    typeof (arg as CacheableKey).cacheKey === "string"
  );
}

function argToken(arg: unknown): string {
  if (isCacheableKey(arg)) {
    const key = arg.cacheKey;
    return `k:${key.length}:${key}`;
  }
  assertSerializableCacheArg(arg);
  const encoded = stableStringify(arg);
  return `v:${encoded.length}:${encoded}`;
}

/** Build the default cache key for a decorated method call. */
export function defaultKey(className: string, methodName: string, args: unknown[]): string {
  // Preserve the simple `Class.method(K)` representation for a single plain
  // CacheableKey token that contains no delimiter or prefix (`:` / `,`) and
  // cannot collide with encoded tokens (`k:<len>:...` / `v:<len>:...`).
  if (
    args.length === 1 &&
    isCacheableKey(args[0]) &&
    SAFE_SINGLE_CACHE_KEY.test(args[0].cacheKey) &&
    !RESERVED_JSON_LITERALS.has(args[0].cacheKey) &&
    !Number.isFinite(Number(args[0].cacheKey))
  ) {
    return assertSafeCacheKeyLength(`${className}.${methodName}(${args[0].cacheKey})`);
  }
  return assertSafeCacheKeyLength(`${className}.${methodName}(${args.map(argToken).join(",")})`);
}

export type CacheKeyBuilder = (args: unknown[], thisArg: unknown) => string;

/** Resolve the effective cache key from an explicit override or the default. */
export function resolveKey(
  override: string | CacheKeyBuilder | undefined,
  thisArg: unknown,
  methodName: string,
  args: unknown[],
  isStatic = false,
): string {
  if (override !== undefined) {
    if (typeof override === "string") {
      return assertSafeCacheKeyLength(override);
    }
    if (typeof override === "function") {
      const built = override(args, thisArg);
      if (typeof built !== "string") {
        throw new KvdbConfigError("cacheKey builder function must return a string");
      }
      return assertSafeCacheKeyLength(built);
    }
    throw new KvdbConfigError("cacheKey must be a string or a function (args, thisArg) => string");
  }
  const targetCtor =
    typeof thisArg === "function"
      ? thisArg
      : (thisArg as { constructor?: unknown } | null)?.constructor;
  const className =
    typeof thisArg === "function"
      ? (thisArg.name || "Static")
      : ((thisArg as { constructor?: { name?: string } } | null)?.constructor?.name ?? "fn");
  const classId = getClassId(targetCtor);
  const scopedClass = isStatic ? `static:${className}#${classId}` : `${className}#${classId}`;
  return defaultKey(scopedClass, methodName, args);
}
