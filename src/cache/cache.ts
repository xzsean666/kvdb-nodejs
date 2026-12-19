// Cache — tiered multi-store cache facade (docs/ARCHITECTURE.md KD-4).
//
// A Cache wraps an ordered list of KVStore tiers (e.g. memory -> sqlite-memory
// -> sqlite-file). Reads return the first live hit and backfill higher tiers;
// writes go to every tier. `wrap()` memoizes a function's result with optional
// stale-while-revalidate (refreshThreshold), and is the engine the @Cacheable
// decorator delegates to.
//
// Value (de)serialization is centralized in core/serializer.ts; stores only
// ever hold canonical JSON text.

import type { KVStore, RawEntry } from "./types.js";
import { MemoryStore } from "./stores/memory-store.js";
import { SqliteCacheStore } from "./stores/sqlite-store.js";
import { serializeFast, deserialize } from "../core/serializer.js";
import { remainingTtl } from "../core/expiry.js";
import { KvdbConfigError, KvdbConnectionError } from "../core/errors.js";

import { RedisStore } from "./stores/redis-store.js";

/** A store, or shorthand spec resolved into one. */
export type CacheStoreSpec =
  | KVStore
  | "memory"
  | "sqlite-memory"
  | "redis"
  | { driver: "memory"; max?: number }
  | { driver: "sqlite-memory"; table?: string }
  | { driver: "sqlite"; file: string; table?: string }
  | { driver: "redis"; url?: string; keyPrefix?: string };

export interface CacheOptions {
  /** Ordered tiers, highest priority first. */
  stores?: CacheStoreSpec[];
  /** Shorthand for a single-tier cache. Ignored if `stores` is given. */
  driver?: CacheStoreSpec;
  /** Default TTL (ms) applied when a write omits one. */
  defaultTtlMs?: number;
}

export interface WrapOptions {
  ttlMs?: number;
  /**
   * If the cached entry's remaining TTL drops below this many ms, `wrap`
   * returns the stale value and refreshes it in the background.
   */
  refreshThreshold?: number;
}

function isKVStore(spec: CacheStoreSpec): spec is KVStore {
  return typeof spec === "object" && typeof (spec as KVStore).get === "function";
}

function resolveStore(spec: CacheStoreSpec): KVStore {
  if (isKVStore(spec)) return spec;
  if (spec === "memory") return new MemoryStore();
  if (spec === "sqlite-memory") return new SqliteCacheStore({ file: ":memory:" });
  if (spec === "redis") return new RedisStore();
  if (typeof spec === "object") {
    switch (spec.driver) {
      case "memory":
        return new MemoryStore({ max: spec.max });
      case "sqlite-memory":
        return new SqliteCacheStore({ file: ":memory:", table: spec.table });
      case "sqlite":
        return new SqliteCacheStore({ file: spec.file, table: spec.table });
      case "redis":
        return new RedisStore({ url: spec.url, keyPrefix: spec.keyPrefix });
    }
  }
  throw new KvdbConfigError(`Unsupported cache store spec: ${JSON.stringify(spec)}`);
}

export class Cache {
  private static readonly MAX_KEY_VERSIONS = 50_000;

  private readonly stores: KVStore[];
  private readonly defaultTtlMs: number | undefined;
  private readonly refreshing = new Set<string>();
  private readonly inFlightMisses = new Map<string, Promise<unknown>>();
  private readonly keyVersions = new Map<string, number>();
  private readonly activeWrites = new Map<string, number>();
  private activeGlobalOps = 0;
  private globalVersion = 0;
  private closed = false;
  private closePromise?: Promise<void>;

  constructor(options: CacheOptions = {}) {
    const specs =
      options.stores ?? (options.driver ? [options.driver] : ["memory" as const]);
    if (specs.length === 0) {
      throw new KvdbConfigError("Cache requires at least one store");
    }
    const resolved: KVStore[] = [];
    try {
      for (const spec of specs) {
        resolved.push(resolveStore(spec));
      }
    } catch (err) {
      for (const s of resolved) {
        try {
          void Promise.resolve(s.close?.()).catch(() => {});
        } catch {
          // Best-effort cleanup of already-initialized tiers before rethrowing.
        }
      }
      throw err;
    }
    this.stores = resolved;
    this.defaultTtlMs = options.defaultTtlMs;
  }

  private assertOpen(): void {
    if (this.closed) {
      throw new KvdbConnectionError("Cache is closed");
    }
  }

  private beginWrite(key: string): void {
    this.activeWrites.set(key, (this.activeWrites.get(key) ?? 0) + 1);
    this.bumpKeyVersion(key);
  }

  private endWrite(key: string): void {
    const cur = this.activeWrites.get(key) ?? 0;
    if (cur <= 1) this.activeWrites.delete(key);
    else this.activeWrites.set(key, cur - 1);
    this.bumpKeyVersion(key);
  }

  private beginGlobalOp(inFlightPrefix?: string): void {
    this.activeGlobalOps++;
    this.globalVersion++;
    this.keyVersions.clear();
    if (inFlightPrefix === undefined) {
      this.inFlightMisses.clear();
    } else {
      for (const k of this.inFlightMisses.keys()) {
        if (k.startsWith(inFlightPrefix)) {
          this.inFlightMisses.delete(k);
        }
      }
    }
  }

  private endGlobalOp(): void {
    if (this.activeGlobalOps > 0) this.activeGlobalOps--;
    this.globalVersion++;
    this.keyVersions.clear();
  }

  private bumpKeyVersion(key: string): void {
    const prev = this.keyVersions.get(key);
    if (prev !== undefined) {
      this.keyVersions.delete(key);
      this.keyVersions.set(key, prev + 1);
      return;
    }
    if (this.keyVersions.size >= Cache.MAX_KEY_VERSIONS) {
      this.keyVersions.clear();
      this.globalVersion++;
    }
    this.keyVersions.set(key, 1);
  }

  private currentVersion(key: string): string {
    return `${this.globalVersion}:${this.keyVersions.get(key) ?? 0}`;
  }

  async get<V>(key: string): Promise<V | undefined> {
    this.assertOpen();
    const hit = await this.readRaw(key);
    return hit === undefined ? undefined : deserialize<V>(hit.value);
  }

  async getMany<V>(keys: readonly string[]): Promise<(V | undefined)[]> {
    this.assertOpen();
    if (keys.length === 0) return [];
    const rawHits: (RawEntry | undefined)[] = new Array(keys.length);
    let pendingIndices = keys.map((_, i) => i);

    for (let tier = 0; tier < this.stores.length && pendingIndices.length > 0; tier++) {
      if (this.closed) break;
      const store = this.stores[tier]!;
      const tierKeys = pendingIndices.map((idx) => keys[idx]!);
      const startVersions = tier > 0 ? tierKeys.map((k) => this.currentVersion(k)) : undefined;
      const entries = store.getMany
        ? await store.getMany(tierKeys)
        : await Promise.all(tierKeys.map((k) => store.get(k)));

      const nextPending: number[] = [];
      const toBackfill = new Map<string, { key: string; entry: RawEntry; startVersion: string }>();
      for (let i = 0; i < entries.length; i++) {
        const idx = pendingIndices[i]!;
        const entry = entries[i];
        if (entry === undefined) {
          nextPending.push(idx);
          continue;
        }
        const key = keys[idx]!;
        if (
          tier > 0 &&
          (this.closed ||
            this.activeGlobalOps > 0 ||
            this.currentVersion(key) !== startVersions![i] ||
            (this.activeWrites.get(key) ?? 0) > 0)
        ) {
          if (this.closed || this.activeGlobalOps > 0 || (this.activeWrites.get(key) ?? 0) > 0) {
            rawHits[idx] = undefined;
          } else {
            rawHits[idx] = await this.recheckEarlierTiers(key, tier);
          }
        } else {
          rawHits[idx] = entry;
          if (tier > 0 && !toBackfill.has(key)) {
            toBackfill.set(key, { key, entry, startVersion: startVersions![i]! });
          }
        }
      }
      if (toBackfill.size > 0) {
        await Promise.all(
          Array.from(toBackfill.values(), ({ key, entry, startVersion }) =>
            this.backfill(key, entry, tier, startVersion),
          ),
        );
      }
      pendingIndices = nextPending;
    }

    return rawHits.map((hit) => (hit === undefined ? undefined : deserialize<V>(hit.value)));
  }

  private async bestEffortInvalidate(stores: readonly KVStore[], keys: readonly string[]): Promise<void> {
    if (stores.length === 0 || keys.length === 0) return;
    await Promise.allSettled(
      stores.map(async (store) => {
        if (keys.length > 1 && store.deleteMany) {
          await store.deleteMany([...keys]);
          return;
        }
        for (const k of keys) {
          await store.delete(k);
        }
      }),
    );
  }

  async set<V>(key: string, value: V, ttlOrOpts?: number | { ttlMs?: number }): Promise<void> {
    this.assertOpen();
    if (value === undefined) {
      await this.delete(key);
      return;
    }
    const text = serializeFast(value);
    const ttlMs = typeof ttlOrOpts === "number" ? ttlOrOpts : ttlOrOpts?.ttlMs;
    const effectiveTtl = ttlMs ?? this.defaultTtlMs;
    this.beginWrite(key);
    this.inFlightMisses.delete(key);
    try {
      const results = await Promise.allSettled(
        this.stores.map(async (store) => store.set(key, text, effectiveTtl)),
      );
      const firstRejected = results.find(
        (result): result is PromiseRejectedResult => result.status === "rejected",
      );
      if (firstRejected) {
        await this.bestEffortInvalidate(
          this.stores.filter((_, i) => results[i]!.status === "fulfilled"),
          [key],
        );
        throw firstRejected.reason;
      }
    } finally {
      this.endWrite(key);
    }
  }

  async setMany<V>(
    entries: readonly { key: string; value: V; ttlMs?: number }[],
  ): Promise<void> {
    this.assertOpen();
    if (entries.length === 0) return;
    // Last write wins per key so delete-after-set or set-after-delete preserves input order.
    const latestByKey = new Map<string, { key: string; value: V; ttlMs?: number }>();
    for (const entry of entries) {
      latestByKey.set(entry.key, entry);
    }
    // Prepare and serialize all entries BEFORE marking writes active so a
    // serialization error cannot leak activeWrites or evict inFlightMisses.
    const toDelete: string[] = [];
    const toWrite: { key: string; value: string; ttlMs?: number }[] = [];
    const trackedKeys: string[] = [];
    for (const entry of latestByKey.values()) {
      trackedKeys.push(entry.key);
      if (entry.value === undefined) {
        toDelete.push(entry.key);
      } else {
        toWrite.push({
          key: entry.key,
          value: serializeFast(entry.value),
          ttlMs: entry.ttlMs ?? this.defaultTtlMs,
        });
      }
    }
    for (const k of trackedKeys) {
      this.beginWrite(k);
      this.inFlightMisses.delete(k);
    }
    try {
      if (toDelete.length > 0) {
        const delResults = await Promise.allSettled(
          this.stores.map(async (store) => {
            if (store.deleteMany) return store.deleteMany(toDelete);
            for (const k of toDelete) await store.delete(k);
            return 0;
          }),
        );
        const firstDelRejected = delResults.find(
          (result): result is PromiseRejectedResult => result.status === "rejected",
        );
        if (firstDelRejected) {
          throw firstDelRejected.reason;
        }
      }
      if (toWrite.length > 0) {
        const writeResults = await Promise.allSettled(
          this.stores.map(async (store) =>
            store.setMany
              ? store.setMany(toWrite)
              : Promise.all(toWrite.map((e) => store.set(e.key, e.value, e.ttlMs))),
          ),
        );
        const firstWriteRejected = writeResults.find(
          (result): result is PromiseRejectedResult => result.status === "rejected",
        );
        if (firstWriteRejected) {
          await this.bestEffortInvalidate(
            this.stores.filter((_, i) => writeResults[i]!.status === "fulfilled"),
            toWrite.map((e) => e.key),
          );
          throw firstWriteRejected.reason;
        }
      }
    } finally {
      for (const k of trackedKeys) this.endWrite(k);
    }
  }

  async delete(key: string): Promise<boolean> {
    this.assertOpen();
    this.beginWrite(key);
    this.inFlightMisses.delete(key);
    try {
      const results = await Promise.allSettled(
        this.stores.map(async (store) => store.delete(key)),
      );
      const firstRejected = results.find(
        (result): result is PromiseRejectedResult => result.status === "rejected",
      );
      if (firstRejected) {
        await this.bestEffortInvalidate(
          this.stores.filter((_, i) => results[i]!.status === "fulfilled"),
          [key],
        );
        throw firstRejected.reason;
      }
      return results.some((r) => r.status === "fulfilled" && r.value);
    } finally {
      this.endWrite(key);
    }
  }

  async deleteMany(keys: readonly string[]): Promise<number> {
    this.assertOpen();
    if (keys.length === 0) return 0;
    const keyList = [...new Set(keys)];
    for (const k of keyList) {
      this.beginWrite(k);
      this.inFlightMisses.delete(k);
    }
    try {
      const results = await Promise.allSettled(
        this.stores.map(async (store) => {
          if (store.deleteMany) return store.deleteMany(keyList);
          let n = 0;
          for (const k of keyList) {
            if (await store.delete(k)) n++;
          }
          return n;
        }),
      );
      const firstRejected = results.find(
        (result): result is PromiseRejectedResult => result.status === "rejected",
      );
      if (firstRejected) {
        await this.bestEffortInvalidate(
          this.stores.filter((_, i) => results[i]!.status === "fulfilled"),
          keyList,
        );
        throw firstRejected.reason;
      }
      const counts = results
        .filter((r): r is PromiseFulfilledResult<number> => r.status === "fulfilled")
        .map((r) => r.value);
      return Math.max(0, ...counts);
    } finally {
      for (const k of keyList) this.endWrite(k);
    }
  }

  async deleteByPrefix(prefix: string): Promise<number> {
    this.assertOpen();
    this.beginGlobalOp(prefix);
    try {
      const results = await Promise.all(
        this.stores.map(async (store) => {
          if (store.deleteByPrefix) {
            return store.deleteByPrefix(prefix);
          }
          if (store.iterator) {
            const keys: string[] = [];
            for await (const [key] of store.iterator(prefix)) {
              keys.push(key);
            }
            if (keys.length === 0) return 0;
            if (store.deleteMany) {
              return store.deleteMany(keys);
            }
            let count = 0;
            for (const k of keys) {
              if (await store.delete(k)) count++;
            }
            return count;
          }
          return 0;
        }),
      );
      return Math.max(0, ...results);
    } finally {
      this.endGlobalOp();
    }
  }

  async clear(): Promise<void> {
    this.assertOpen();
    this.beginGlobalOp();
    try {
      await Promise.all(this.stores.map((store) => store.clear()));
    } finally {
      this.endGlobalOp();
    }
  }

  async wrap<V>(key: string, fn: () => Promise<V>, options: WrapOptions = {}): Promise<V> {
    this.assertOpen();
    const inFlight = this.inFlightMisses.get(key);
    if (inFlight !== undefined) {
      return inFlight as Promise<V>;
    }

    const startVersion = this.currentVersion(key);
    let runner!: Promise<V>;
    runner = (async () => {
      try {
        const hit = await this.readRaw(key);
        if (hit !== undefined) {
          const value = deserialize<V>(hit.value);
          const threshold = options.refreshThreshold;
          if (threshold !== undefined && remainingTtl(hit, Date.now()) < threshold) {
            this.refreshInBackground(key, fn, options.ttlMs);
          }
          return value;
        }

        const value = await fn();
        if (!this.closed && this.activeGlobalOps === 0 && this.currentVersion(key) === startVersion) {
          await this.set(key, value, options.ttlMs);
        }
        return value;
      } finally {
        if (this.inFlightMisses.get(key) === runner) {
          this.inFlightMisses.delete(key);
        }
      }
    })();

    this.inFlightMisses.set(key, runner);
    return runner;
  }

  /** Read the first live entry across tiers, backfilling higher (closer) tiers safely. */
  private async readRaw(key: string): Promise<RawEntry | undefined> {
    const startVersion = this.currentVersion(key);
    for (let tier = 0; tier < this.stores.length; tier++) {
      if (this.closed) return undefined;
      const store = this.stores[tier]!;
      const entry = await store.get(key);
      if (entry === undefined) continue;
      if (tier > 0) {
        if (
          this.closed ||
          this.activeGlobalOps > 0 ||
          this.currentVersion(key) !== startVersion ||
          (this.activeWrites.get(key) ?? 0) > 0
        ) {
          if (this.closed || this.activeGlobalOps > 0 || (this.activeWrites.get(key) ?? 0) > 0) {
            return undefined;
          }
          return this.recheckEarlierTiers(key, tier);
        }
        await this.backfill(key, entry, tier, startVersion);
      }
      return entry;
    }
    return undefined;
  }

  /** Re-check all tiers ahead of `foundTier` after a concurrent version bump settled. */
  private async recheckEarlierTiers(key: string, foundTier: number): Promise<RawEntry | undefined> {
    for (let t = 0; t < foundTier; t++) {
      if (this.closed || this.activeGlobalOps > 0 || (this.activeWrites.get(key) ?? 0) > 0) {
        return undefined;
      }
      const entry = await this.stores[t]!.get(key);
      if (entry !== undefined) {
        if (this.closed || this.activeGlobalOps > 0 || (this.activeWrites.get(key) ?? 0) > 0) {
          return undefined;
        }
        return entry;
      }
    }
    return undefined;
  }

  /** Populate tiers above the one that produced the hit, preserving remaining TTL. */
  private async backfill(
    key: string,
    entry: RawEntry,
    foundTier: number,
    startVersion?: string,
  ): Promise<void> {
    const remaining = remainingTtl(entry, Date.now());
    if (Number.isNaN(remaining) || remaining <= 0) return;
    const ttlMs = remaining === Infinity ? undefined : Math.max(1, Math.floor(remaining));
    for (let tier = 0; tier < foundTier; tier++) {
      if (
        this.closed ||
        this.activeGlobalOps > 0 ||
        (startVersion !== undefined &&
          (this.currentVersion(key) !== startVersion || (this.activeWrites.get(key) ?? 0) > 0))
      ) {
        return;
      }
      try {
        await this.stores[tier]!.set(key, entry.value, ttlMs);
      } catch {
        // Best-effort backfill: a transient higher-tier failure must not fail a valid hit.
      }
    }
  }

  private refreshInBackground<V>(
    key: string,
    fn: () => Promise<V>,
    ttlMs: number | undefined,
  ): void {
    if (this.closed || this.refreshing.has(key)) return;
    this.refreshing.add(key);
    const startVersion = this.currentVersion(key);
    void (async () => {
      try {
        const value = await fn();
        if (!this.closed && this.activeGlobalOps === 0 && this.currentVersion(key) === startVersion) {
          await this.set(key, value, ttlMs);
        }
      } catch {
        // Stale value was already returned to the caller; a failed background
        // refresh leaves the existing entry in place. Intentionally swallowed.
      } finally {
        this.refreshing.delete(key);
      }
    })();
  }

  async close(): Promise<void> {
    if (this.closePromise) return this.closePromise;
    this.closed = true;
    this.globalVersion++;
    this.inFlightMisses.clear();
    this.refreshing.clear();
    this.activeWrites.clear();
    this.keyVersions.clear();
    this.activeGlobalOps = 0;
    this.closePromise = Promise.allSettled(
      this.stores.map(async (store) => store.close?.()),
    ).then((results) => {
      const firstRejected = results.find(
        (result): result is PromiseRejectedResult => result.status === "rejected",
      );
      if (firstRejected) {
        throw firstRejected.reason;
      }
    });
    return this.closePromise;
  }
}
