// Shared TTL/expiry helpers (docs/ARCHITECTURE.md KD-6, §4.1).
//
// Expiry is computed from an absolute `expiresAt` (epoch millis). Backends
// without native TTL (SQLite, Postgres) and the in-memory cache all use these
// helpers so expiry semantics are identical everywhere.

import type { RawEntry } from "../cache/types.js";

/** True when a TTL means the entry expires immediately (zero, negative, or NaN). */
export function isImmediateExpiryTtl(ttlMs: number | undefined): boolean {
  return ttlMs !== undefined && (Number.isNaN(ttlMs) || ttlMs <= 0);
}

/** Convert a relative TTL (ms) into an absolute expiry timestamp, if provided. */
export function expiresAtFromTtl(ttlMs: number | undefined, nowMs: number): number | undefined {
  if (ttlMs === undefined || ttlMs === Infinity) return undefined;
  if (Number.isNaN(ttlMs) || ttlMs <= 0) return nowMs;
  if (!Number.isFinite(ttlMs)) return undefined;
  const sum = nowMs + Math.floor(ttlMs);
  return Number.isSafeInteger(sum) ? sum : undefined;
}

/** True if the entry has expired as of `nowMs`. */
export function isExpired(entry: RawEntry, nowMs: number): boolean {
  return (
    entry.expiresAt !== undefined &&
    entry.expiresAt !== null &&
    entry.expiresAt <= nowMs
  );
}

/** Remaining lifetime in ms, or Infinity if the entry never expires. */
export function remainingTtl(entry: RawEntry, nowMs: number): number {
  return entry.expiresAt === undefined ? Infinity : entry.expiresAt - nowMs;
}
