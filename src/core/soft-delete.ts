// Soft-delete marker, wrapping, and restoration helpers.

export const SOFT_DELETE_WRAPPER_KEY = "__kvdb_soft_deleted_wrapper";

export function isSoftDeletedValue(value: unknown): boolean {
  if (value === undefined || value === null || typeof value !== "object" || Array.isArray(value)) {
    return false;
  }
  if (!Object.hasOwn(value, "_deletedAt")) return false;
  const deletedAt = (value as Record<string, unknown>)._deletedAt;
  return deletedAt !== undefined && deletedAt !== null;
}

/**
 * Wrap or mark a stored value with `_deletedAt`.
 * - Plain objects (not arrays, not already carrying `_value` or `_deletedAt` ambiguity) receive `_deletedAt` in-place.
 * - Primitives, arrays, and objects that already contain `_value` or `_deletedAt` use an explicit wrapper flag.
 */
export function markSoftDeleted<T>(value: T, deletedAt = Date.now()): T {
  if (
    value !== null &&
    typeof value === "object" &&
    !Array.isArray(value) &&
    !Object.hasOwn(value, "_value") &&
    !Object.hasOwn(value, "_deletedAt") &&
    !Object.hasOwn(value, SOFT_DELETE_WRAPPER_KEY)
  ) {
    return { ...(value as Record<string, unknown>), _deletedAt: deletedAt } as T;
  }
  return {
    [SOFT_DELETE_WRAPPER_KEY]: true,
    _value: value,
    _deletedAt: deletedAt,
  } as unknown as T;
}

/**
 * Restore a soft-deleted value back to its original shape.
 */
export function unwrapSoftDeleted<T>(value: unknown): T | undefined {
  if (!isSoftDeletedValue(value)) return undefined;
  const obj = value as Record<string, unknown>;
  if (obj[SOFT_DELETE_WRAPPER_KEY] === true) {
    return obj._value as T;
  }
  // Backward compatibility with legacy { _value, _deletedAt } wrappers
  if (
    Object.hasOwn(obj, "_value") &&
    Object.keys(obj).length === 2 &&
    (obj._value === null || typeof obj._value !== "object" || Array.isArray(obj._value))
  ) {
    return obj._value as T;
  }
  const copy: Record<string, unknown> = { ...obj };
  delete copy._deletedAt;
  return copy as T;
}
