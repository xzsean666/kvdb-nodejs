// TableCacheCoordinator — isolates query cache epoch tracking, mutation fencing,
// and point/batch cache synchronization from Table CRUD logic.

import { randomBytes } from "node:crypto";
import type { Cache } from "../cache/cache.js";
import type { KeyScope } from "./key.js";
import { namespacePrefix, toPhysicalKey } from "./key.js";
import { canonicalQueryString } from "./table-query.js";
import type { FindQuery, QueryCacheOptions } from "./table-query.js";

/** Default TTL (ms) for query cache entries when `queryCache: true` omits `ttlMs`. */
export const DEFAULT_QUERY_CACHE_TTL_MS = 60_000;

export interface TableCacheConfig {
  cache?: Cache;
  ownsCache?: boolean;
  scope: KeyScope;
  schemaName?: string;
  queryCache?: boolean | QueryCacheOptions;
  isInTransaction: () => boolean;
  registerTxCacheInvalidation?: (fn: () => Promise<void>) => void;
}

export class TableCacheCoordinator<Value> {
  readonly cache: Cache | undefined;
  readonly queryCacheEnabled: boolean;
  readonly queryCacheTtlMs: number | undefined;
  private readonly queryCachePrefix: string;
  private readonly queryCacheEpochKey: string;
  private readonly instanceQueryNonce = randomBytes(6).toString("hex");
  private localQueryEpoch = 0;
  private lastQueryEpochValue: string | undefined;
  private queryCacheDirty = false;
  private activeQueryCacheReads = 0;
  private mutationSeq = 0;
  private evictedWatermark = 0;
  private globalMutationVersion = 0;
  private readonly keyMutationVersions = new Map<string, number>();

  constructor(private readonly config: TableCacheConfig) {
    this.cache = config.cache;
    this.queryCachePrefix = `_qc:${config.scope.tablePrefix}${config.scope.namespace}:`;
    this.queryCacheEpochKey = `_qce:${config.scope.tablePrefix}${config.scope.namespace}`;
    if (typeof config.queryCache === "boolean") {
      this.queryCacheEnabled = config.queryCache;
      this.queryCacheTtlMs = config.queryCache ? DEFAULT_QUERY_CACHE_TTL_MS : undefined;
    } else if (config.queryCache && typeof config.queryCache === "object") {
      this.queryCacheEnabled = config.queryCache.enabled ?? true;
      this.queryCacheTtlMs = config.queryCache.ttlMs ?? DEFAULT_QUERY_CACHE_TTL_MS;
    } else {
      this.queryCacheEnabled = false;
      this.queryCacheTtlMs = undefined;
    }
  }

  private schemaCachePrefix(): string {
    return `schema:${this.config.schemaName ?? `${this.config.scope.tablePrefix}${this.config.scope.namespace}`}:`;
  }

  cacheKey(key: string, isSchema: boolean): string {
    return isSchema
      ? `${this.schemaCachePrefix()}${key}`
      : toPhysicalKey(this.config.scope, key);
  }

  private nextQueryEpoch(): string {
    this.localQueryEpoch += 1;
    const epoch = `${Date.now()}-${this.instanceQueryNonce}-${this.localQueryEpoch}`;
    this.lastQueryEpochValue = epoch;
    return epoch;
  }

  private async getQueryCacheEpoch(): Promise<string> {
    if (!this.cache) return "0";
    const startLocalEpoch = this.localQueryEpoch;
    const existing = await this.cache.get<string>(this.queryCacheEpochKey);
    if (existing) return existing;
    if (this.localQueryEpoch !== startLocalEpoch && this.lastQueryEpochValue) {
      return this.lastQueryEpochValue;
    }
    const fresh = this.nextQueryEpoch();
    if (this.lastQueryEpochValue === fresh) {
      await this.cache.set(this.queryCacheEpochKey, fresh, Infinity);
    }
    // If an invalidation bumped the epoch while cache.set was in flight, restore the latest epoch.
    if (this.lastQueryEpochValue && this.lastQueryEpochValue !== fresh) {
      await this.cache.set(this.queryCacheEpochKey, this.lastQueryEpochValue, Infinity);
    }
    return this.lastQueryEpochValue ?? fresh;
  }

  async queryCacheKey(
    kind: "find" | "count" | "records",
    query: FindQuery,
  ): Promise<string | undefined> {
    if (!this.queryCacheEnabled || !this.cache || this.config.isInTransaction()) {
      return undefined;
    }
    this.activeQueryCacheReads += 1;
    try {
      const epoch = await this.getQueryCacheEpoch();
      return `${this.queryCachePrefix}v${epoch}:${kind}:${canonicalQueryString(query)}`;
    } catch (err) {
      this.activeQueryCacheReads = Math.max(0, this.activeQueryCacheReads - 1);
      throw err;
    }
  }

  endQueryCacheRead(): void {
    this.activeQueryCacheReads = Math.max(0, this.activeQueryCacheReads - 1);
  }

  markQueryCachePopulated(): void {
    this.queryCacheDirty = true;
  }

  async invalidateQueryCache(): Promise<void> {
    if (!this.queryCacheEnabled || !this.cache) return;
    if (this.config.isInTransaction() && this.config.registerTxCacheInvalidation) {
      this.config.registerTxCacheInvalidation(async () => {
        this.queryCacheDirty = false;
        await this.cache!.set(this.queryCacheEpochKey, this.nextQueryEpoch(), Infinity);
      });
      return;
    }
    // Only skip epoch writes when this table exclusively owns its local cache,
    // has no cached queries, and has no in-flight query reads about to populate it.
    if (this.config.ownsCache && !this.queryCacheDirty && this.activeQueryCacheReads === 0) return;
    this.queryCacheDirty = false;
    await this.cache.set(this.queryCacheEpochKey, this.nextQueryEpoch(), Infinity);
  }

  async syncCacheOnWrite(
    cKey: string,
    value: Value | undefined,
    ttlMs?: number,
    skipCache?: boolean,
  ): Promise<void> {
    if (!this.cache) return;
    if (this.config.isInTransaction() && this.config.registerTxCacheInvalidation) {
      this.config.registerTxCacheInvalidation(async () => {
        await this.cache!.delete(cKey);
      });
      return;
    }
    if (value === undefined || skipCache) {
      await this.cache.delete(cKey);
    } else {
      await this.cache.set(cKey, value, ttlMs);
    }
  }

  async syncCacheBatch(
    items: ReadonlyArray<{ cKey: string; value: Value | undefined; ttlMs?: number; skipCache?: boolean }>,
  ): Promise<void> {
    if (!this.cache || items.length === 0) return;
    if (items.length === 1) {
      const only = items[0]!;
      await this.syncCacheOnWrite(only.cKey, only.value, only.ttlMs, only.skipCache);
      return;
    }
    if (this.config.isInTransaction() && this.config.registerTxCacheInvalidation) {
      const cKeys = items.map((item) => item.cKey);
      this.config.registerTxCacheInvalidation(async () => {
        await this.cache!.deleteMany(cKeys);
      });
      return;
    }
    const toSet: { key: string; value: Value; ttlMs?: number }[] = [];
    const toDelete: string[] = [];
    for (const item of items) {
      if (item.value === undefined || item.skipCache) {
        toDelete.push(item.cKey);
      } else {
        toSet.push({ key: item.cKey, value: item.value, ttlMs: item.ttlMs });
      }
    }
    if (toSet.length > 0) await this.cache.setMany(toSet);
    if (toDelete.length > 0) await this.cache.deleteMany(toDelete);
  }

  async invalidateCachePrefix(prefix: string): Promise<void> {
    if (!this.cache) return;
    if (this.config.isInTransaction() && this.config.registerTxCacheInvalidation) {
      this.config.registerTxCacheInvalidation(async () => {
        this.bumpAllMutations();
        await this.cache!.deleteByPrefix(prefix);
      });
      return;
    }
    await this.cache.deleteByPrefix(prefix);
  }

  async invalidateAllTableCaches(isSchema: boolean): Promise<void> {
    if (!this.cache) return;
    await this.invalidateQueryCache();
    const pointPrefix = isSchema
      ? this.schemaCachePrefix()
      : namespacePrefix(this.config.scope);
    await this.invalidateCachePrefix(pointPrefix);
  }

  bumpKeyMutation(strKey: string): void {
    const next = ++this.mutationSeq;
    if (this.keyMutationVersions.size >= 10_000) {
      // Evict oldest ~25% in insertion order; evictedWatermark prevents token reuse
      // without invalidating unaffected hot keys.
      const toEvict = Math.floor(this.keyMutationVersions.size / 4);
      let removed = 0;
      for (const [oldKey, oldSeq] of this.keyMutationVersions) {
        this.keyMutationVersions.delete(oldKey);
        if (oldSeq > this.evictedWatermark) this.evictedWatermark = oldSeq;
        if (++removed >= toEvict) break;
      }
    }
    this.keyMutationVersions.delete(strKey);
    this.keyMutationVersions.set(strKey, next);
  }

  bumpAllMutations(): void {
    this.globalMutationVersion++;
    this.keyMutationVersions.clear();
    this.evictedWatermark = 0;
  }

  mutationToken(strKey: string): string {
    const ver = this.keyMutationVersions.get(strKey);
    return ver !== undefined
      ? `${this.globalMutationVersion}:${ver}`
      : `${this.globalMutationVersion}:~${this.evictedWatermark}`;
  }
}
