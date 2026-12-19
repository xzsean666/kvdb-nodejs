// Cache-key generation for method decorators (docs/SPEC.md §9, KD-5).
//
// Default key = `<ClassName>.<method>(<stable args>)`. Stability comes from the
// canonical serializer (sorted object keys), so equivalent arguments always map
// to the same key. An argument may opt out of serialization by implementing
// CacheableKey — useful for large or circular objects.

import { stableStringify } from "../core/serializer.js";

/** An argument can supply its own cache token instead of being serialized. */
export interface CacheableKey {
  cacheKey: string;
}

const SAFE_SINGLE_CACHE_KEY = /^[A-Za-z0-9_.-]+$/;
const RESERVED_JSON_LITERALS = new Set(["null", "true", "false", "undefined"]);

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
    return `${className}.${methodName}(${args[0].cacheKey})`;
  }
  return `${className}.${methodName}(${args.map(argToken).join(",")})`;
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
  if (typeof override === "string") return override;
  if (typeof override === "function") return override(args, thisArg);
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
