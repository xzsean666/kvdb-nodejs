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
  private queryCacheDirty = false;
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

  cacheKey(key: string, isSchema: boolean): string {
    return isSchema
      ? `schema:${this.config.scope.tablePrefix}${this.config.schemaName ?? this.config.scope.namespace}:${key}`
      : toPhysicalKey(this.config.scope, key);
  }

  private nextQueryEpoch(): string {
    this.localQueryEpoch += 1;
    return `${Date.now()}-${this.instanceQueryNonce}-${this.localQueryEpoch}`;
  }

  private async getQueryCacheEpoch(): Promise<string> {
    if (!this.cache) return "0";
    const existing = await this.cache.get<string>(this.queryCacheEpochKey);
    if (existing) return existing;
    const fresh = this.nextQueryEpoch();
    await this.cache.set(this.queryCacheEpochKey, fresh, Infinity);
    return fresh;
  }

  async queryCacheKey(
    kind: "find" | "count" | "records",
    query: FindQuery,
  ): Promise<string | undefined> {
    if (!this.queryCacheEnabled || !this.cache || this.config.isInTransaction()) {
      return undefined;
    }
    const epoch = await this.getQueryCacheEpoch();
    return `${this.queryCachePrefix}v${epoch}:${kind}:${canonicalQueryString(query)}`;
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
    // Only skip epoch writes when this table exclusively owns its local cache and has no cached queries
    if (this.config.ownsCache && !this.queryCacheDirty) return;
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
    if (value === undefined) {
      await this.cache.delete(cKey);
    } else if (!skipCache) {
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
      if (item.value === undefined) {
        toDelete.push(item.cKey);
      } else if (!item.skipCache) {
        toSet.push({ key: item.cKey, value: item.value, ttlMs: item.ttlMs });
      }
    }
    if (toSet.length > 0) await this.cache.setMany(toSet);
    if (toDelete.length > 0) await this.cache.deleteMany(toDelete);
  }

  async invalidateAllTableCaches(isSchema: boolean): Promise<void> {
    if (!this.cache) return;
    await this.invalidateQueryCache();
    const pointPrefix = isSchema
      ? `schema:${this.config.scope.tablePrefix}${this.config.schemaName ?? this.config.scope.namespace}:`
      : namespacePrefix(this.config.scope);
    await this.cache.deleteByPrefix(pointPrefix);
  }

  bumpKeyMutation(strKey: string): void {
    const next = (this.keyMutationVersions.get(strKey) ?? 0) + 1;
    if (this.keyMutationVersions.size > 10_000) {
      this.keyMutationVersions.clear();
      this.globalMutationVersion++;
    }
    this.keyMutationVersions.set(strKey, next);
  }

  bumpAllMutations(): void {
    this.globalMutationVersion++;
    this.keyMutationVersions.clear();
  }

  mutationToken(strKey: string): string {
    return `${this.globalMutationVersion}:${this.keyMutationVersions.get(strKey) ?? 0}`;
  }
}
