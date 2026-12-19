// In-memory KVStore backed by lru-cache v11 (docs/ARCHITECTURE.md KD-4, KD-5).
//
// Capacity is bounded by `max` (lru-cache requires a bound — an unbounded
// memory cache is an anti-pattern). Logical expiry is enforced here via the
// shared expiry helpers so behavior matches the SQLite/Postgres stores exactly.

import { LRUCache } from "lru-cache";
import type { KVStore, RawEntry } from "../types.js";
import { expiresAtFromTtl, isExpired } from "../../core/expiry.js";
import { KvdbConfigError } from "../../core/errors.js";

export interface MemoryStoreOptions {
  /** Maximum number of entries before least-recently-used eviction. Default 1000. */
  max?: number;
}

export class MemoryStore implements KVStore {
  private readonly entries: LRUCache<string, RawEntry>;

  constructor(options: MemoryStoreOptions = {}) {
    const max = options.max ?? 1000;
    if (typeof max !== "number" || !Number.isSafeInteger(max) || max <= 0) {
      throw new KvdbConfigError(
        `Invalid MemoryStore max option: expected positive safe integer, got ${String(options.max)}`,
      );
    }
    this.entries = new LRUCache<string, RawEntry>({ max, perf: Date });
  }

  get(key: string): RawEntry | undefined {
    const entry = this.entries.get(key);
    if (entry === undefined) return undefined;
    if (isExpired(entry, Date.now())) {
      this.entries.delete(key);
      return undefined;
    }
    return entry;
  }

  set(key: string, value: string, ttlMs?: number): void {
    if (ttlMs !== undefined && (Number.isNaN(ttlMs) || ttlMs <= 0)) {
      this.entries.delete(key);
      return;
    }
    const now = Date.now();
    const expiresAt = expiresAtFromTtl(ttlMs, now);
    if (this.entries.size >= this.entries.max && !this.entries.has(key)) {
      this.entries.purgeStale();
    }
    const lruTtl = expiresAt !== undefined ? Math.max(1, expiresAt - now) : 0;
    this.entries.set(key, { value, expiresAt }, { ttl: lruTtl });
  }

  delete(key: string): boolean {
    return this.entries.delete(key);
  }

  has(key: string): boolean {
    return this.get(key) !== undefined;
  }

  clear(): void {
    this.entries.clear();
  }

  deleteByPrefix(prefix: string): number {
    const now = Date.now();
    const keysToDelete: string[] = [];
    let count = 0;
    for (const [key, entry] of this.entries.entries()) {
      if (key.startsWith(prefix)) {
        keysToDelete.push(key);
        if (!isExpired(entry, now)) count++;
      }
    }
    for (const key of keysToDelete) {
      this.entries.delete(key);
    }
    return count;
  }

  async *iterator(prefix?: string): AsyncGenerator<[string, RawEntry]> {
    const now = Date.now();
    for (const [key, entry] of this.entries.entries()) {
      if (prefix !== undefined && !key.startsWith(prefix)) continue;
      if (isExpired(entry, now)) continue;
      yield [key, entry];
    }
  }
}
