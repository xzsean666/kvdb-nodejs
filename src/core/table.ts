// Table / Namespace — the CRUD + Query facade users operate on (docs/SPEC.md §3-6).
//
// A Table owns no connection; it asks its parent KVDB for the (lazily connected)
// Driver on each call. Batch flushing, query diagnostics, and patch/TTL helpers
// live in `table-batch.ts`, `table-query.ts`, and `table-mutations.ts`.

import { randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";
import type { Driver, SchemaTableDriver, UpdateResult } from "../drivers/types.js";
import type { Cache } from "../cache/cache.js";
import type { RawEntry } from "../cache/types.js";
import type { JsonValue } from "../types/json.js";
import { serializeFast, deserialize } from "./serializer.js";
import { KvdbConflictError, KvdbError, KvdbNotFoundError, KvdbSchemaError } from "./errors.js";
import { toPhysicalKey, toUserKey, toPhysicalPrefix, namespacePrefix } from "./key.js";
import type { KeyScope } from "./key.js";
import { parsePath } from "../query/parser.js";
import { parseSelectPaths, projectValue } from "../query/projection.js";
import { collectFieldPaths } from "../query/paths.js";
import type { HookRuntime } from "../plugins/runtime.js";
import type { AutoIndexManager } from "./auto-index.js";
import type {
  TableSchema,
  MultiKeySchema,
  PhysicalRecord,
  KeyDefinition,
  TableIndexDefinition,
  MultiKeyIndexDefinition,
} from "./table-schema.js";
import {
  resolveSchemaKeysForSet,
  resolveSchemaKeysForUpdate,
  validateColumnValues,
} from "./table-schema.js";
import { WriteBatcher, DEFAULT_AUTOBATCH_OPTIONS } from "./batcher.js";
import type { AutoBatchOptions } from "./batcher.js";
import { isSoftDeletedValue, markSoftDeleted, unwrapSoftDeleted } from "./soft-delete.js";
import { createKeyvAdapter } from "../adapters/keyv.js";
import type { KeyvStoreAdapter } from "../adapters/keyv.js";
import { BlobStorage } from "../blob/blob.js";
import type { BlobMeta, BlobOptions } from "../blob/types.js";
import type { PubSubManager } from "../pubsub/pubsub.js";
import type { Subscription, TableWatchEvent } from "../pubsub/types.js";
import type { MetricsCollector } from "../metrics/metrics.js";
import {
  buildExplainResult,
  canonicalQueryString,
  prepareKvQuery,
  prepareSchemaQuery,
} from "./table-query.js";
import type { FindQuery, QueryCacheOptions, QueryExplainResult } from "./table-query.js";
import {
  applyPatch,
  assertPrimitiveKey,
  isPlainObject,
  safeClone,
  ttlFromExpiry,
} from "./table-mutations.js";
import type { InsertOptions, SetOptions, UpdateOptions, UpdatePatch } from "./table-mutations.js";
import { flushTableBatch, readBatchOverlay } from "./table-batch.js";

export type {
  FindQuery,
  QueryExplainResult,
  QueryCacheOptions,
  InsertOptions,
  SetOptions,
  UpdateOptions,
  UpdatePatch,
};

export interface PaginateQuery extends FindQuery {
  page?: number;
  pageSize?: number;
}

export interface PaginatedResult<Value> {
  items: Array<{ key: string; value: Value }>;
  total: number;
  page: number;
  pageSize: number;
  totalPages: number;
  hasNext: boolean;
  hasPrev: boolean;
}

export interface TableDependencies {
  /** Resolve the lazily-connected driver. */
  getDriver: () => Promise<Driver>;
  scope: KeyScope;
  /** Optional point-read cache shared from the KVDB instance. */
  cache?: Cache;
  /** Hook runtime (no-op when no plugins are registered). */
  hooks: HookRuntime;
  /** Optional auto-index manager (opt-in via KVDBOptions.autoIndex). */
  autoIndex?: AutoIndexManager;
  schemaName?: string;
  schema?: TableSchema | MultiKeySchema;
  /** Optional micro-batch and coalescing options. */
  autoBatch?: boolean | AutoBatchOptions;
  /** Query result caching configuration. */
  queryCache?: boolean | QueryCacheOptions;
  /** Enable logical soft delete. Default: false. */
  softDelete?: boolean;
  /** Internal SDK table flag (skips user hooks and isolates batching/cache). */
  internal?: boolean;
  /** Returns true when running inside an active `KVDB.transaction()` callback. */
  isInTransaction?: () => boolean;
  /** Registers cache invalidations to run only after an enclosing transaction commits. */
  registerTxCacheInvalidation?: (fn: () => Promise<void>) => void;
  /** Provider for PubSubManager instance. */
  getPubSub?: (createIfMissing?: boolean) => PubSubManager | undefined;
  /** Operational metrics collector. */
  metrics?: MetricsCollector;
}

export class Table<
  Value = JsonValue,
  Columns extends Record<string, unknown> = Record<string, unknown>,
> {
  private readonly writeBatcher?: WriteBatcher<Value>;
  private readonly autoBatchOptions?: AutoBatchOptions;
  private readonly queryCacheEnabled: boolean;
  private readonly queryCacheTtlMs?: number;
  private readonly queryCachePrefix: string;
  private readonly queryCacheEpochKey: string;
  private readonly instanceQueryNonce = Math.random().toString(36).slice(2, 8);
  private localQueryEpoch = 0;
  private readonly keyMutationVersions = new Map<string, number>();
  private globalMutationVersion = 0;
  private readonly activeUpdates = new Map<string, Promise<unknown>>();
  private readonly inFlightGetOrSet = new Map<string, Promise<Value>>();
  private schemaDriverPromise: Promise<SchemaTableDriver | undefined> | undefined;

  constructor(private readonly deps: TableDependencies) {
    const opts =
      typeof deps.autoBatch === "boolean"
        ? deps.autoBatch
          ? DEFAULT_AUTOBATCH_OPTIONS
          : undefined
        : deps.autoBatch;
    if (opts) {
      this.autoBatchOptions = opts;
      this.writeBatcher = new WriteBatcher<Value>(
        async (payload) =>
          flushTableBatch(
            {
              scope: this.deps.scope,
              namespace: this.namespace,
              cache: this.deps.cache,
              hooks: this.deps.hooks,
              writeBatcher: this.writeBatcher,
              autoBatchOptions: this.autoBatchOptions,
              cacheKey: (k, isSchema) => this.cacheKey(k, isSchema),
              getDriver: () => this.deps.getDriver(),
              getSchemaDriver: () => this.schemaDriver(),
              invalidateQueryCache: () => this.invalidateQueryCache(),
            },
            payload,
          ),
        opts,
      );
    }
    this.queryCachePrefix = `_qc:${deps.scope.tablePrefix}${this.namespace}:`;
    this.queryCacheEpochKey = `_qce:${deps.scope.tablePrefix}${this.namespace}`;
    if (typeof deps.queryCache === "boolean") {
      this.queryCacheEnabled = deps.queryCache;
    } else if (deps.queryCache && typeof deps.queryCache === "object") {
      this.queryCacheEnabled = deps.queryCache.enabled ?? true;
      this.queryCacheTtlMs = deps.queryCache.ttlMs;
    } else {
      this.queryCacheEnabled = false;
    }
  }

  private get namespace(): string {
    return this.deps.scope.namespace;
  }

  private get inTransaction(): boolean {
    return Boolean(this.deps.isInTransaction?.());
  }

  /** Optional point-read cache instance associated with this table. */
  get cache(): Cache | undefined {
    return this.deps.cache;
  }

  /** Count of write operations waiting in the auto-batch buffer. */
  get pendingBatchCount(): number {
    return this.writeBatcher?.pendingCount ?? 0;
  }

  /** The physical schema associated with this table, if any. */
  get schema(): TableSchema | MultiKeySchema | undefined {
    return this.deps.schema;
  }

  /** Whether logical soft delete is enabled for this table. */
  get softDeleteEnabled(): boolean {
    return Boolean(this.deps.softDelete);
  }

  /** Whether this table is an internal coordination table. */
  get isInternal(): boolean {
    return Boolean(this.deps.internal);
  }

  /** Resolve physical driver key for this table's namespace (used by internal coordinators). */
  resolvePhysicalKey(key: string | number): string {
    return toPhysicalKey(this.deps.scope, String(key));
  }

  /** Resolve underlying storage driver (used for native capability fast-paths). */
  getDriver(): Promise<Driver> {
    return this.deps.getDriver();
  }

  /** Immediately flushes all queued writes in the auto-batch buffer. */
  async flush(): Promise<void> {
    if (this.writeBatcher) await this.writeBatcher.flush();
  }

  /** Discard any remaining buffered writes/timers (used on shutdown). */
  discardPendingBatch(error?: Error): void {
    this.writeBatcher?.clear(error);
  }

  private nextQueryEpoch(): string {
    this.localQueryEpoch += 1;
    return `${Date.now()}-${this.instanceQueryNonce}-${this.localQueryEpoch}`;
  }

  private async getQueryCacheEpoch(): Promise<string> {
    if (!this.deps.cache) return "0";
    const existing = await this.deps.cache.get<string>(this.queryCacheEpochKey);
    if (existing) return existing;
    const fresh = this.nextQueryEpoch();
    await this.deps.cache.set(this.queryCacheEpochKey, fresh, Infinity);
    return fresh;
  }

  private async queryCacheKey(
    kind: "find" | "count" | "records",
    query: FindQuery,
  ): Promise<string | undefined> {
    if (!this.queryCacheEnabled || !this.deps.cache || this.inTransaction) return undefined;
    const epoch = await this.getQueryCacheEpoch();
    return `${this.queryCachePrefix}v${epoch}:${kind}:${canonicalQueryString(query)}`;
  }

  private async invalidateQueryCache(): Promise<void> {
    if (!this.queryCacheEnabled || !this.deps.cache) return;
    if (this.inTransaction && this.deps.registerTxCacheInvalidation) {
      this.deps.registerTxCacheInvalidation(async () => {
        await this.deps.cache!.set(this.queryCacheEpochKey, this.nextQueryEpoch(), Infinity);
      });
      return;
    }
    await this.deps.cache.set(this.queryCacheEpochKey, this.nextQueryEpoch(), Infinity);
  }

  private async syncCacheOnWrite(
    cKey: string,
    value: Value | undefined,
    ttlMs?: number,
    skipCache?: boolean,
  ): Promise<void> {
    if (!this.deps.cache) return;
    if (this.inTransaction && this.deps.registerTxCacheInvalidation) {
      this.deps.registerTxCacheInvalidation(async () => {
        await this.deps.cache!.delete(cKey);
      });
      return;
    }
    if (value === undefined) {
      await this.deps.cache.delete(cKey);
    } else if (!skipCache) {
      await this.deps.cache.set(cKey, value, ttlMs);
    }
  }

  private async syncCacheBatch(
    items: ReadonlyArray<{ cKey: string; value: Value | undefined; ttlMs?: number; skipCache?: boolean }>,
  ): Promise<void> {
    if (!this.deps.cache || items.length === 0) return;
    if (items.length === 1) {
      const only = items[0]!;
      await this.syncCacheOnWrite(only.cKey, only.value, only.ttlMs, only.skipCache);
      return;
    }
    if (this.inTransaction && this.deps.registerTxCacheInvalidation) {
      const cKeys = items.map((item) => item.cKey);
      this.deps.registerTxCacheInvalidation(async () => {
        await this.deps.cache!.deleteMany(cKeys);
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
    if (toSet.length > 0) await this.deps.cache.setMany(toSet);
    if (toDelete.length > 0) await this.deps.cache.deleteMany(toDelete);
  }

  private async invalidateAllTableCaches(isSchema: boolean): Promise<void> {
    if (!this.deps.cache) return;
    await this.invalidateQueryCache();
    const pointPrefix = isSchema
      ? `schema:${this.deps.scope.tablePrefix}${this.deps.schemaName ?? this.namespace}:`
      : namespacePrefix(this.deps.scope);
    await this.deps.cache.deleteByPrefix(pointPrefix);
  }

  private bumpKeyMutation(strKey: string): void {
    const next = (this.keyMutationVersions.get(strKey) ?? 0) + 1;
    if (this.keyMutationVersions.size > 10_000) {
      this.keyMutationVersions.clear();
      this.globalMutationVersion++;
    }
    this.keyMutationVersions.set(strKey, next);
  }

  private bumpAllMutations(): void {
    this.globalMutationVersion++;
    this.keyMutationVersions.clear();
  }

  private mutationToken(strKey: string): string {
    return `${this.globalMutationVersion}:${this.keyMutationVersions.get(strKey) ?? 0}`;
  }

  private cacheKey(key: string, isSchema: boolean): string {
    return isSchema
      ? `schema:${this.deps.scope.tablePrefix}${this.deps.schemaName ?? this.namespace}:${key}`
      : toPhysicalKey(this.deps.scope, key);
  }

  private notifyWatch(key: string, value: Value | undefined, type: "set" | "delete"): void {
    if (this.namespace.startsWith("_kvdb_") || this.namespace.startsWith("__kvdb_")) {
      return;
    }
    const ps = this.deps.getPubSub?.(false);
    if (ps) {
      const evt: TableWatchEvent<Value> = { key, value, type, timestamp: Date.now() };
      ps.publish(`_watch:${this.namespace}:${key}`, evt).catch(() => {});
      ps.publish(`_watch:${this.namespace}:*`, evt).catch(() => {});
    }
  }

  private async emitWriteEffects(
    items: ReadonlyArray<{ strKey: string; cKey: string; value: Value; ttlMs?: number; skipCache?: boolean }>,
  ): Promise<void> {
    await this.syncCacheBatch(items);
    if (this.deps.hooks.has("afterWrite")) {
      for (const item of items) {
        await this.deps.hooks.run("afterWrite", {
          namespace: this.namespace,
          key: item.strKey,
          value: item.value as JsonValue,
          ttlMs: item.ttlMs,
        });
      }
    }
    await this.invalidateQueryCache();
    for (const item of items) {
      this.notifyWatch(item.strKey, item.value, "set");
    }
  }

  private async applyAfterReadValue(key: string, value: Value | undefined): Promise<Value | undefined> {
    if (!this.deps.hooks.has("afterRead")) return value;
    const after = await this.deps.hooks.run("afterRead", {
      namespace: this.namespace,
      key,
      value: value as JsonValue | undefined,
    });
    return after.value as Value | undefined;
  }

  private async applyAfterReadRows<T extends { key: string | number; value: Value }>(
    rows: T[],
  ): Promise<T[]> {
    if (!this.deps.hooks.has("afterRead") || rows.length === 0) return rows;
    const out: T[] = new Array(rows.length);
    for (let i = 0; i < rows.length; i++) {
      const row = rows[i]!;
      const transformed = await this.applyAfterReadValue(String(row.key), row.value);
      out[i] = { ...row, value: transformed as Value };
    }
    return out;
  }

  private async awaitActiveUpdatesForKeys(keys: readonly (string | number)[]): Promise<void> {
    for (const k of keys) {
      const p = this.activeUpdates.get(String(k));
      if (p) await p.catch(() => {});
    }
  }

  private runWithActiveUpdateLock<T>(strKey: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.activeUpdates.get(strKey);
    const next = (prev ? prev.catch(() => {}) : Promise.resolve()).then(fn);
    this.activeUpdates.set(strKey, next);
    const cleanup = () => {
      if (this.activeUpdates.get(strKey) === next) {
        this.activeUpdates.delete(strKey);
      }
    };
    void next.then(cleanup, cleanup);
    return next;
  }

  private async flushPendingBatchIfAny(): Promise<void> {
    if (this.inTransaction) return;
    if (
      this.writeBatcher &&
      (this.writeBatcher.pendingCount > 0 || this.writeBatcher.isFlushingNow)
    ) {
      await this.writeBatcher.flush();
    }
  }

  private async schemaDriver(): Promise<SchemaTableDriver | undefined> {
    if (this.schemaDriverPromise) return this.schemaDriverPromise;
    this.schemaDriverPromise = (async () => {
      if (!this.deps.schema && !this.deps.schemaName) return undefined;
      const driver = await this.deps.getDriver();
      if (!driver.openSchemaTable) {
        if (this.deps.schema) {
          throw new KvdbError("UNSUPPORTED", "Driver does not support physical schema tables");
        }
        return undefined;
      }
      if (this.deps.schema) {
        return await driver.openSchemaTable(
          this.deps.schemaName ?? this.namespace,
          this.deps.schema,
        );
      }
      try {
        return await driver.openSchemaTable(this.deps.schemaName ?? this.namespace, undefined);
      } catch {
        return undefined;
      }
    })().catch((err) => {
      this.schemaDriverPromise = undefined;
      throw err;
    });
    return this.schemaDriverPromise;
  }

  async set(key: string | number, value: Value, options: SetOptions<Columns> = {}): Promise<void> {
    assertPrimitiveKey(key);
    const start = performance.now();
    // KD-7: storing undefined is a deletion.
    if (value === undefined) {
      await this.delete(key);
      return;
    }
    const strKey = String(key);
    if (this.activeUpdates.has(strKey)) await this.awaitActiveUpdatesForKeys([key]);

    const before = this.deps.hooks.has("beforeWrite")
      ? await this.deps.hooks.run("beforeWrite", {
          namespace: this.namespace,
          key: strKey,
          value: value as JsonValue,
          ttlMs: options.ttlMs,
        })
      : { namespace: this.namespace, key: strKey, value: value as JsonValue, ttlMs: options.ttlMs };

    if (this.writeBatcher && !this.inTransaction) {
      // Eagerly validate JSON serializability and schema columns so invalid input fails immediately
      serializeFast(before.value);
      const explicitKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
      const autoSync = options.autoSyncKeys !== false;
      const resolvedKeys = this.deps.schema
        ? resolveSchemaKeysForSet(this.deps.schema, before.value, explicitKeys, autoSync, value)
        : explicitKeys;
      if (this.deps.schema) {
        validateColumnValues(this.deps.schema, resolvedKeys);
      }
      await this.writeBatcher.enqueue({
        key,
        value: before.value as Value,
        keys: resolvedKeys,
        autoSyncKeys: autoSync,
        ttlMs: before.ttlMs,
        skipCache: options.skipCache,
      });
      this.bumpKeyMutation(strKey);
      this.notifyWatch(strKey, before.value as Value, "set");
      this.deps.metrics?.recordWrite(performance.now() - start, true, strKey, this.namespace, "set");
      return;
    }

    this.bumpKeyMutation(strKey);
    const schema = await this.schemaDriver();
    const cKey = this.cacheKey(strKey, Boolean(schema));
    if (schema) {
      const explicitKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
      const resolvedKeys = resolveSchemaKeysForSet(
        schema.schema,
        before.value,
        explicitKeys,
        options.autoSyncKeys !== false,
        value,
      );
      const columns = validateColumnValues(schema.schema, resolvedKeys);
      await schema.setRecord(key, serializeFast(before.value), columns, before.ttlMs);
    } else {
      const driver = await this.deps.getDriver();
      await driver.set(cKey, serializeFast(before.value), before.ttlMs);
    }

    await this.emitWriteEffects([
      {
        strKey,
        cKey,
        value: before.value as Value,
        ttlMs: before.ttlMs,
        skipCache: options.skipCache,
      },
    ]);
    this.deps.metrics?.recordWrite(performance.now() - start, true, strKey, this.namespace, "set");
  }

  async update(
    key: string | number,
    patch: UpdatePatch<Value>,
    options: UpdateOptions<Columns, Value> = {},
  ): Promise<Value> {
    assertPrimitiveKey(key);
    const strKey = String(key);

    return this.runWithActiveUpdateLock(strKey, async () => {
      if (this.writeBatcher && !this.inTransaction) {
        const pending = this.writeBatcher.getPending(key);
        if (pending) {
          const pendingExpired =
            pending.type === "set" &&
            pending.item?.ttlMs !== undefined &&
            Date.now() - (pending.item.enqueuedAt ?? 0) >= pending.item.ttlMs;
          const pendingSoftDeleted =
            this.softDeleteEnabled &&
            pending.type === "set" &&
            isSoftDeletedValue(pending.item?.value);
          if (pending.type === "delete" || pendingExpired || pendingSoftDeleted) {
            if (!options.upsert) {
              throw new KvdbError(
                "QUERY",
                `Cannot update key "${key}" in namespace "${this.deps.schemaName ?? this.namespace}": it does not exist`,
              );
            }
            const base =
              typeof options.default === "function" ? (options.default as any)() : options.default;
            const written = applyPatch(base as Value, patch);
            const explicitKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
            const autoSync = options.autoSyncKeys !== false;
            const rawKeys = this.deps.schema
              ? resolveSchemaKeysForSet(this.deps.schema, written, explicitKeys, autoSync)
              : explicitKeys;
            const before = this.deps.hooks.has("beforeWrite")
              ? await this.deps.hooks.run("beforeWrite", {
                  namespace: this.namespace,
                  key: strKey,
                  value: written as JsonValue,
                  ttlMs: options.ttlMs,
                })
              : { namespace: this.namespace, key: strKey, value: written as JsonValue, ttlMs: options.ttlMs };
            serializeFast(before.value);
            const finalKeys = this.deps.schema
              ? resolveSchemaKeysForSet(this.deps.schema, before.value, explicitKeys, autoSync)
              : rawKeys;
            if (this.deps.schema) {
              validateColumnValues(this.deps.schema, finalKeys);
            }
            await this.writeBatcher.enqueue({
              key,
              value: before.value as Value,
              keys: finalKeys,
              autoSyncKeys: autoSync,
              ttlMs: before.ttlMs,
              skipCache: options.skipCache,
            });
            this.bumpKeyMutation(strKey);
            this.notifyWatch(strKey, before.value as Value, "set");
            return before.value as Value;
          }
          const clonedPending = safeClone(pending.item?.value as Value);
          const written = applyPatch(clonedPending, patch);
          const effectiveTtl = options.ttlMs ?? pending.item?.ttlMs;
          const explicitKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
          const autoSync = options.autoSyncKeys !== false;
          const rawKeys = this.deps.schema
            ? resolveSchemaKeysForUpdate(
                this.deps.schema,
                written,
                pending.item?.keys,
                explicitKeys,
                autoSync,
              )
            : (explicitKeys ?? pending.item?.keys);
          const before = this.deps.hooks.has("beforeWrite")
            ? await this.deps.hooks.run("beforeWrite", {
                namespace: this.namespace,
                key: strKey,
                value: written as JsonValue,
                ttlMs: effectiveTtl,
              })
            : { namespace: this.namespace, key: strKey, value: written as JsonValue, ttlMs: effectiveTtl };
          serializeFast(before.value);
          const finalKeys = this.deps.schema
            ? resolveSchemaKeysForUpdate(
                this.deps.schema,
                before.value,
                pending.item?.keys,
                explicitKeys,
                autoSync,
              )
            : rawKeys;
          if (this.deps.schema) {
            validateColumnValues(this.deps.schema, finalKeys);
          }
          await this.writeBatcher.enqueue({
            key,
            value: before.value as Value,
            keys: finalKeys,
            autoSyncKeys: autoSync,
            ttlMs: before.ttlMs,
            skipCache: options.skipCache,
          });
          this.bumpKeyMutation(strKey);
          this.notifyWatch(strKey, before.value as Value, "set");
          return before.value as Value;
        }
        if (this.writeBatcher.hasPending(key) || this.writeBatcher.getInFlight(key)) {
          await this.writeBatcher.flush();
        }
      }
      return this.executeDirectUpdate(key, strKey, patch, options);
    });
  }

  private computeUpdateMutation(
    current: { value: string; expiresAt?: number; columns?: Record<string, unknown> } | undefined,
    keyLabel: string,
    patch: UpdatePatch<Value>,
    options: UpdateOptions<Columns, Value>,
    schemaObj?: TableSchema,
  ): { written: Value; writtenTtl: number | undefined; result: UpdateResult } {
    const parsedVal = current ? deserialize<Value>(current.value) : undefined;
    const effectivelyMissing =
      current === undefined || (this.softDeleteEnabled && isSoftDeletedValue(parsedVal));
    if (effectivelyMissing) {
      if (!options.upsert) {
        throw new KvdbError(
          "QUERY",
          `Cannot update key "${keyLabel}" in namespace "${this.deps.schemaName ?? this.namespace}": it does not exist`,
        );
      }
      const base =
        typeof options.default === "function" ? (options.default as any)() : options.default;
      const written = applyPatch(base as Value, patch);
      const writtenTtl = options.ttlMs;
      const explicitKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
      const colsToWrite = schemaObj
        ? resolveSchemaKeysForSet(
            schemaObj,
            written,
            explicitKeys ?? current?.columns,
            options.autoSyncKeys !== false,
          )
        : undefined;
      return {
        written,
        writtenTtl,
        result: {
          value: serializeFast(written as JsonValue),
          ttlMs: writtenTtl,
          columns: schemaObj
            ? validateColumnValues(schemaObj, colsToWrite)
            : undefined,
        },
      };
    }

    const written = applyPatch(parsedVal as Value, patch);
    const writtenTtl = options.ttlMs ?? ttlFromExpiry(current.expiresAt);
    const explicitKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
    const colsToUpdate = schemaObj
      ? resolveSchemaKeysForUpdate(
          schemaObj,
          written,
          current.columns,
          explicitKeys,
          options.autoSyncKeys !== false,
        )
      : undefined;
    return {
      written,
      writtenTtl,
      result: {
        value: serializeFast(written as JsonValue),
        ttlMs: writtenTtl,
        columns:
          schemaObj && colsToUpdate
            ? validateColumnValues(schemaObj, colsToUpdate)
            : undefined,
      },
    };
  }

  private async executeDirectUpdate(
    key: string | number,
    strKey: string,
    patch: UpdatePatch<Value>,
    options: UpdateOptions<Columns, Value>,
  ): Promise<Value> {
    this.bumpKeyMutation(strKey);
    const schema = await this.schemaDriver();
    const cKey = this.cacheKey(strKey, Boolean(schema));
    let written!: Value;
    let writtenTtl: number | undefined;
    const hasBeforeWrite = this.deps.hooks.has("beforeWrite");

    if (schema) {
      if (schema.updateRecord && !hasBeforeWrite) {
        await schema.updateRecord(key, (current) => {
          const out = this.computeUpdateMutation(current, strKey, patch, options, schema.schema);
          written = out.written;
          writtenTtl = out.writtenTtl;
          return out.result;
        });
      } else {
        const record = await schema.getRecord(key);
        const out = this.computeUpdateMutation(record, strKey, patch, options, schema.schema);
        written = out.written;
        writtenTtl = out.writtenTtl;
        let encoded = out.result.value;
        if (hasBeforeWrite) {
          const before = await this.deps.hooks.run("beforeWrite", {
            namespace: this.namespace,
            key: strKey,
            value: written as JsonValue,
            ttlMs: writtenTtl,
          });
          written = before.value as Value;
          writtenTtl = before.ttlMs;
          encoded = serializeFast(written as JsonValue);
        }
        await schema.setRecord(
          key,
          encoded,
          out.result.columns ?? record?.columns ?? {},
          writtenTtl,
        );
      }
    } else {
      const driver = await this.deps.getDriver();
      const mutate = (current: RawEntry | undefined): UpdateResult => {
        const out = this.computeUpdateMutation(current, strKey, patch, options);
        written = out.written;
        writtenTtl = out.writtenTtl;
        return out.result;
      };
      if (driver.update && !hasBeforeWrite) {
        await driver.update(cKey, mutate);
      } else {
        const res = mutate(await driver.get(cKey));
        let encoded = res.value;
        if (hasBeforeWrite) {
          const before = await this.deps.hooks.run("beforeWrite", {
            namespace: this.namespace,
            key: strKey,
            value: written as JsonValue,
            ttlMs: writtenTtl,
          });
          written = before.value as Value;
          writtenTtl = before.ttlMs;
          encoded = serializeFast(written as JsonValue);
        }
        await driver.set(cKey, encoded, writtenTtl);
      }
    }

    await this.emitWriteEffects([{ strKey, cKey, value: written, ttlMs: writtenTtl, skipCache: options.skipCache }]);
    return written;
  }

  /**
   * Atomically read-modify-write a schema table record (both value and secondary keys/columns)
   * under row-level lock or transaction.
   */
  async updateRecord(
    key: string | number,
    mutate: (current: { value: Value; columns: Columns; expiresAt?: number } | undefined) => {
      value?: Value;
      columns?: Partial<Columns>;
      ttlMs?: number;
    },
  ): Promise<{ value: Value; columns: Columns }> {
    assertPrimitiveKey(key);
    const strKey = String(key);
    return this.runWithActiveUpdateLock(strKey, async () => {
      await this.flushPendingBatchIfAny();
      this.bumpKeyMutation(strKey);
      const schema = await this.schemaDriver();
      if (!schema) {
        throw new KvdbError(
          "CONFIG",
          `Cannot call updateRecord() on table "${this.namespace}": table is not a Schema Table.`,
        );
      }

      const cKey = this.cacheKey(strKey, true);
      let finalValue!: Value;
      let finalColumns!: Columns;
      let finalTtl: number | undefined;
      const hasBeforeWrite = this.deps.hooks.has("beforeWrite");

      const buildMutation = (
        current: { value: string; columns: Record<string, unknown>; expiresAt?: number } | undefined,
      ): UpdateResult => {
        const parsedCurrent = current
          ? {
              value: deserialize<Value>(current.value),
              columns: current.columns as Columns,
              expiresAt: current.expiresAt,
            }
          : undefined;
        const mutation = mutate(parsedCurrent);
        finalValue =
          mutation.value !== undefined
            ? mutation.value
            : parsedCurrent
              ? parsedCurrent.value
              : (undefined as any);
        const mergedCols =
          resolveSchemaKeysForUpdate(
            schema.schema,
            finalValue,
            parsedCurrent?.columns,
            mutation.columns as Record<string, unknown> | undefined,
            true,
          ) ??
          ({
            ...(parsedCurrent ? parsedCurrent.columns : {}),
            ...(mutation.columns ?? {}),
          } as Record<string, unknown>);
        const validatedCols = validateColumnValues(schema.schema, mergedCols);
        finalColumns = validatedCols as Columns;
        finalTtl =
          mutation.ttlMs ??
          (parsedCurrent?.expiresAt ? ttlFromExpiry(parsedCurrent.expiresAt) : undefined);
        return {
          value: serializeFast(finalValue as JsonValue),
          columns: validatedCols,
          ttlMs: finalTtl,
        };
      };

      if (schema.updateRecord && !hasBeforeWrite) {
        await schema.updateRecord(key, buildMutation);
      } else {
        const next = buildMutation(await schema.getRecord(key));
        let encoded = next.value;
        if (hasBeforeWrite) {
          const before = await this.deps.hooks.run("beforeWrite", {
            namespace: this.namespace,
            key: strKey,
            value: finalValue as JsonValue,
            ttlMs: finalTtl,
          });
          finalValue = before.value as Value;
          finalTtl = before.ttlMs;
          encoded = serializeFast(finalValue as JsonValue);
        }
        await schema.setRecord(key, encoded, next.columns ?? {}, finalTtl);
      }

      await this.emitWriteEffects([{ strKey, cKey, value: finalValue, ttlMs: finalTtl }]);
      return { value: finalValue, columns: finalColumns };
    });
  }

  async get(
    key: string | number,
    options: { includeDeleted?: boolean; skipCache?: boolean } = {},
  ): Promise<Value | undefined> {
    assertPrimitiveKey(key);
    const start = performance.now();
    const strKey = String(key);
    if (this.activeUpdates.has(strKey)) await this.awaitActiveUpdatesForKeys([key]);
    if (this.deps.hooks.has("beforeRead")) {
      await this.deps.hooks.run("beforeRead", {
        namespace: this.namespace,
        key: strKey,
        value: undefined,
      });
    }

    const overlay = readBatchOverlay(this.writeBatcher, this.inTransaction, key);
    let value = overlay.value;

    if (!overlay.handled) {
      const schema = await this.schemaDriver();
      const cKey = this.cacheKey(strKey, Boolean(schema));
      const useCache = Boolean(this.deps.cache && !options.skipCache && !this.inTransaction);
      const cached = useCache
        ? await this.deps.cache!.get<Value>(cKey)
        : undefined;
      if (cached !== undefined) {
        this.deps.metrics?.recordCache(true);
        value = cached;
      } else {
        this.deps.metrics?.recordCache(false);
        const mutToken = this.mutationToken(strKey);
        const rawEntry = schema
          ? await schema.getRecord(key)
          : await (await this.deps.getDriver()).get(cKey);
        if (rawEntry !== undefined) {
          value = deserialize<Value>(rawEntry.value);
          if (useCache && this.mutationToken(strKey) === mutToken) {
            await this.deps.cache!.set(cKey, value, ttlFromExpiry(rawEntry.expiresAt));
          }
        }
      }
    }

    if (this.softDeleteEnabled && !options.includeDeleted && isSoftDeletedValue(value)) {
      value = undefined;
    }

    const finalValue = await this.applyAfterReadValue(strKey, value);
    this.deps.metrics?.recordRead(performance.now() - start, finalValue !== undefined, strKey, this.namespace, "get");
    return finalValue;
  }

  private async mutateExistingRecord(
    key: string | number,
    transform: (val: Value, expiresAt?: number) => { next: Value; skip?: boolean },
  ): Promise<{ changed: boolean; written?: Value; ttlMs?: number; cKey: string }> {
    const strKey = String(key);
    await this.flushPendingBatchIfAny();
    const schema = await this.schemaDriver();
    const cKey = this.cacheKey(strKey, Boolean(schema));
    let changed = false;
    let written: Value | undefined;
    let ttlMs: number | undefined;

    const runMutate = (entry: { value: string; expiresAt?: number } | undefined): UpdateResult => {
      if (!entry) throw new Error("__KVDB_MUTATE_SKIP__");
      const val = deserialize<Value>(entry.value);
      const res = transform(val, entry.expiresAt);
      if (res.skip) throw new Error("__KVDB_MUTATE_SKIP__");
      written = res.next;
      ttlMs = ttlFromExpiry(entry.expiresAt);
      changed = true;
      return { value: serializeFast(written as JsonValue), ttlMs };
    };

    try {
      if (schema) {
        if (schema.updateRecord) {
          await schema.updateRecord(key, (rec) => {
            const out = runMutate(rec);
            return { ...out, columns: rec!.columns };
          });
        } else {
          const rec = await schema.getRecord(key);
          const out = runMutate(rec);
          await schema.setRecord(key, out.value, rec!.columns, out.ttlMs);
        }
      } else {
        const driver = await this.deps.getDriver();
        if (driver.update) {
          await driver.update(cKey, runMutate);
        } else {
          const entry = await driver.get(cKey);
          const out = runMutate(entry);
          await driver.set(cKey, out.value, out.ttlMs);
        }
      }
    } catch (err: any) {
      if (err?.message !== "__KVDB_MUTATE_SKIP__") throw err;
    }

    return { changed, written, ttlMs, cKey };
  }

  async delete(key: string | number, options?: { hard?: boolean }): Promise<boolean> {
    assertPrimitiveKey(key);
    const start = performance.now();
    const strKey = String(key);

    if (this.softDeleteEnabled && !options?.hard) {
      const updated = await this.runWithActiveUpdateLock(strKey, async () => {
        this.bumpKeyMutation(strKey);
        const deletedAt = Date.now();
        const res = await this.mutateExistingRecord(key, (val) =>
          isSoftDeletedValue(val)
            ? { next: val, skip: true }
            : { next: markSoftDeleted(val, deletedAt) as Value },
        );
        if (res.changed) {
          await this.syncCacheOnWrite(res.cKey, res.written, res.ttlMs);
          await this.invalidateQueryCache();
          this.notifyWatch(strKey, undefined, "delete");
        }
        return res.changed;
      });
      this.deps.metrics?.recordDelete(performance.now() - start, updated, strKey, this.namespace, "delete");
      return updated;
    }

    if (this.activeUpdates.has(strKey)) await this.awaitActiveUpdatesForKeys([key]);
    if (this.writeBatcher && !this.inTransaction) {
      this.bumpKeyMutation(strKey);
      const ok = await this.writeBatcher.enqueueDelete(key);
      if (ok) {
        this.notifyWatch(strKey, undefined, "delete");
      }
      this.deps.metrics?.recordDelete(performance.now() - start, ok, strKey, this.namespace, "delete");
      return ok;
    }

    this.bumpKeyMutation(strKey);
    const schema = await this.schemaDriver();
    const cKey = this.cacheKey(strKey, Boolean(schema));
    await this.syncCacheOnWrite(cKey, undefined);
    const ok = schema
      ? await schema.delete(key)
      : await (await this.deps.getDriver()).delete(cKey);
    if (ok) {
      await this.invalidateQueryCache();
      this.notifyWatch(strKey, undefined, "delete");
    }
    this.deps.metrics?.recordDelete(performance.now() - start, ok, strKey, this.namespace, "delete");
    return ok;
  }

  /** Restore a logically soft-deleted record. */
  async restore(key: string | number): Promise<boolean> {
    assertPrimitiveKey(key);
    const strKey = String(key);
    return this.runWithActiveUpdateLock(strKey, async () => {
      this.bumpKeyMutation(strKey);
      const res = await this.mutateExistingRecord(key, (val) => {
        if (!isSoftDeletedValue(val)) return { next: val, skip: true };
        const restored = unwrapSoftDeleted<Value>(val);
        return restored === undefined ? { next: val, skip: true } : { next: restored };
      });
      if (res.changed) {
        await this.syncCacheOnWrite(res.cKey, res.written, res.ttlMs);
        await this.invalidateQueryCache();
        this.notifyWatch(strKey, res.written, "set");
      }
      return res.changed;
    });
  }

  /** Physically delete a record from the storage driver, bypassing soft delete. */
  async hardDelete(key: string | number): Promise<boolean> {
    return this.delete(key, { hard: true });
  }

  /** Check whether a record exists and is in soft-deleted state. */
  async isDeleted(key: string | number): Promise<boolean> {
    return isSoftDeletedValue(await this.get(key, { includeDeleted: true }));
  }

  async exists(key: string | number): Promise<boolean> {
    assertPrimitiveKey(key);
    const strKey = String(key);
    if (this.activeUpdates.has(strKey)) await this.awaitActiveUpdatesForKeys([key]);
    if (this.softDeleteEnabled) {
      return (await this.get(key)) !== undefined;
    }
    const overlay = readBatchOverlay(this.writeBatcher, this.inTransaction, key);
    if (overlay.handled) return overlay.value !== undefined;
    const schema = await this.schemaDriver();
    if (schema) return (await schema.getRecord(key)) !== undefined;
    return (await this.deps.getDriver()).has(toPhysicalKey(this.deps.scope, strKey));
  }

  /** Clear this namespace only (not the whole backend). */
  async clear(): Promise<void> {
    if (this.activeUpdates.size > 0) {
      await Promise.allSettled(Array.from(this.activeUpdates.values()));
    }
    if (this.writeBatcher && !this.inTransaction) await this.writeBatcher.flush();
    this.bumpAllMutations();
    const schema = await this.schemaDriver();
    if (schema) {
      await schema.clear();
      await this.invalidateAllTableCaches(true);
      return;
    }
    await (await this.deps.getDriver()).deleteByPrefix(namespacePrefix(this.deps.scope));
    await this.invalidateAllTableCaches(false);
  }

  async getMany(
    keys: (string | number)[],
    options: { skipCache?: boolean; includeDeleted?: boolean } = {},
  ): Promise<(Value | undefined)[]> {
    for (const k of keys) assertPrimitiveKey(k);
    if (keys.length === 0) return [];

    const start = performance.now();
    await this.awaitActiveUpdatesForKeys(keys);
    await this.flushPendingBatchIfAny();

    const strKeys = keys.map(String);
    if (this.deps.hooks.has("beforeRead")) {
      for (const sk of strKeys) {
        await this.deps.hooks.run("beforeRead", {
          namespace: this.namespace,
          key: sk,
          value: undefined,
        });
      }
    }

    const schema = await this.schemaDriver();
    if (schema && !schema.getRecords) {
      const results = await Promise.all(
        keys.map(async (k, idx) => {
          const sk = strKeys[idx]!;
          const cKey = this.cacheKey(sk, true);
          let val =
            this.deps.cache && !options.skipCache && !this.inTransaction
              ? await this.deps.cache.get<Value>(cKey)
              : undefined;
          if (val !== undefined) {
            this.deps.metrics?.recordCache(true);
          } else {
            this.deps.metrics?.recordCache(false);
            const mutToken = this.mutationToken(sk);
            const rec = await schema.getRecord(k);
            if (rec !== undefined) {
              val = deserialize<Awaited<Value>>(rec.value);
              if (
                this.deps.cache &&
                !options.skipCache &&
                !this.inTransaction &&
                this.mutationToken(sk) === mutToken
              ) {
                await this.deps.cache.set(cKey, val, ttlFromExpiry(rec.expiresAt));
              }
            }
          }
          if (this.softDeleteEnabled && !options.includeDeleted && isSoftDeletedValue(val)) {
            val = undefined;
          }
          return this.applyAfterReadValue(sk, val);
        }),
      );
      this.deps.metrics?.recordRead(
        performance.now() - start,
        results.some((v) => v !== undefined),
        undefined,
        this.namespace,
        "getMany",
      );
      return results;
    }

    const isSchema = Boolean(schema);
    const driver = schema ? undefined : await this.deps.getDriver();
    const cacheKeys = strKeys.map((sk) => this.cacheKey(sk, isSchema));
    const results: (Value | undefined)[] = new Array(keys.length);
    const missIndices: number[] = [];
    const missKeys: (string | number)[] = [];
    const missCacheKeys: string[] = [];

    if (this.deps.cache && !options.skipCache && !this.inTransaction) {
      const cachedValues = await this.deps.cache.getMany<Value>(cacheKeys);
      for (let i = 0; i < cachedValues.length; i++) {
        if (cachedValues[i] !== undefined) {
          results[i] = cachedValues[i];
          this.deps.metrics?.recordCache(true);
        } else {
          this.deps.metrics?.recordCache(false);
          missIndices.push(i);
          missKeys.push(keys[i]!);
          missCacheKeys.push(cacheKeys[i]!);
        }
      }
    } else {
      for (let i = 0; i < keys.length; i++) {
        missIndices.push(i);
        missKeys.push(keys[i]!);
        missCacheKeys.push(cacheKeys[i]!);
      }
    }

    if (missKeys.length > 0) {
      const missStrKeys = missKeys.map(String);
      const mutTokens = missStrKeys.map((sk) => this.mutationToken(sk));
      const entries = schema
        ? await schema.getRecords!(missKeys)
        : driver!.getMany
          ? await driver!.getMany(missCacheKeys)
          : await Promise.all(missCacheKeys.map((ck) => driver!.get(ck)));

      const backfills: { key: string; value: Value; ttlMs?: number }[] = [];
      for (let m = 0; m < entries.length; m++) {
        const entry = entries[m];
        if (entry !== undefined) {
          const val = deserialize<Value>(entry.value);
          results[missIndices[m]!] = val;
          if (
            this.deps.cache &&
            !options.skipCache &&
            !this.inTransaction &&
            this.mutationToken(missStrKeys[m]!) === mutTokens[m]
          ) {
            backfills.push({
              key: missCacheKeys[m]!,
              value: val,
              ttlMs: ttlFromExpiry(entry.expiresAt),
            });
          }
        }
      }
      if (backfills.length > 0) await this.deps.cache!.setMany(backfills);
    }

    if (this.softDeleteEnabled && !options.includeDeleted) {
      for (let i = 0; i < results.length; i++) {
        if (isSoftDeletedValue(results[i])) results[i] = undefined;
      }
    }
    if (this.deps.hooks.has("afterRead")) {
      for (let i = 0; i < results.length; i++) {
        results[i] = await this.applyAfterReadValue(strKeys[i]!, results[i]);
      }
    }

    this.deps.metrics?.recordRead(
      performance.now() - start,
      results.some((v) => v !== undefined),
      undefined,
      this.namespace,
      "getMany",
    );
    return results;
  }

  async setMany(
    items: {
      key: string | number;
      value: Value;
      ttlMs?: number;
      keys?: Record<string, unknown>;
      columns?: Record<string, unknown>;
      autoSyncKeys?: boolean;
    }[],
  ): Promise<void> {
    for (const item of items) assertPrimitiveKey(item.key);
    if (items.length === 0) return;
    const start = performance.now();
    await this.awaitActiveUpdatesForKeys(items.map((i) => i.key));
    await this.flushPendingBatchIfAny();
    for (const item of items) {
      this.bumpKeyMutation(String(item.key));
    }

    const effectiveItems = this.deps.hooks.has("beforeWrite")
      ? await Promise.all(
          items.map(async (item) => {
            const ran = await this.deps.hooks.run("beforeWrite", {
              namespace: this.namespace,
              key: String(item.key),
              value: item.value as JsonValue,
              ttlMs: item.ttlMs,
            });
            return { ...item, value: ran.value as Value, ttlMs: ran.ttlMs };
          }),
        )
      : items;

    const schema = await this.schemaDriver();
    const isSchema = Boolean(schema);
    if (schema) {
      const recordsToSet = effectiveItems.map((item, idx) => {
        const explicitKeys = (item.keys ?? item.columns) as Record<string, unknown> | undefined;
        const resolvedKeys = resolveSchemaKeysForSet(
          schema.schema,
          item.value,
          explicitKeys,
          item.autoSyncKeys !== false,
          items[idx]!.value,
        );
        return {
          key: item.key,
          value: serializeFast(item.value),
          columns: validateColumnValues(schema.schema, resolvedKeys),
          ttlMs: item.ttlMs,
        };
      });
      if (schema.setRecords) {
        await schema.setRecords(recordsToSet);
      } else {
        for (const r of recordsToSet) {
          await schema.setRecord(r.key, r.value, r.columns, r.ttlMs);
        }
      }
    } else {
      const driver = await this.deps.getDriver();
      const entries = effectiveItems.map((item) => ({
        key: toPhysicalKey(this.deps.scope, String(item.key)),
        value: serializeFast(item.value),
        ttlMs: item.ttlMs,
      }));
      if (driver.setMany) {
        await driver.setMany(entries);
      } else {
        for (const entry of entries) await driver.set(entry.key, entry.value, entry.ttlMs);
      }
    }

    await this.emitWriteEffects(
      effectiveItems.map((item) => ({
        strKey: String(item.key),
        cKey: this.cacheKey(String(item.key), isSchema),
        value: item.value,
        ttlMs: item.ttlMs,
      })),
    );
    this.deps.metrics?.recordWrite(performance.now() - start, true, undefined, this.namespace, "setMany");
  }

  async deleteMany(keys: (string | number)[]): Promise<number> {
    for (const k of keys) assertPrimitiveKey(k);
    if (keys.length === 0) return 0;
    const start = performance.now();
    await this.awaitActiveUpdatesForKeys(keys);
    await this.flushPendingBatchIfAny();

    // Deduplicate keys while preserving first-seen order
    const seenKeys = new Set<string>();
    const uniqueKeys: (string | number)[] = [];
    for (const k of keys) {
      const sk = String(k);
      if (!seenKeys.has(sk)) {
        seenKeys.add(sk);
        uniqueKeys.push(k);
      }
    }

    if (this.softDeleteEnabled) {
      const schema = await this.schemaDriver();
      if (schema && !schema.getRecords) {
        let count = 0;
        for (const key of uniqueKeys) if (await this.delete(key)) count++;
        return count;
      }

      const deletedAt = Date.now();
      const strKeys = uniqueKeys.map(String);
      for (const sk of strKeys) this.bumpKeyMutation(sk);

      const isSchema = Boolean(schema);
      const driver = schema ? undefined : await this.deps.getDriver();
      const physicalKeys = isSchema
        ? []
        : strKeys.map((sk) => toPhysicalKey(this.deps.scope, sk));
      const existing = schema
        ? await schema.getRecords!(uniqueKeys)
        : driver!.getMany
          ? await driver!.getMany(physicalKeys)
          : await Promise.all(physicalKeys.map((pk) => driver!.get(pk)));

      const toMark: Array<{
        key: string | number;
        cKey: string;
        strKey: string;
        value: string;
        columns?: Record<string, unknown>;
        ttlMs?: number;
        rawVal: Value;
      }> = [];
      for (let i = 0; i < existing.length; i++) {
        const entry = existing[i];
        if (!entry) continue;
        const val = deserialize<Value>(entry.value);
        if (isSoftDeletedValue(val)) continue;
        const softDeleted = markSoftDeleted(val, deletedAt);
        const strKey = strKeys[i]!;
        toMark.push({
          key: isSchema ? uniqueKeys[i]! : physicalKeys[i]!,
          cKey: isSchema ? this.cacheKey(strKey, true) : physicalKeys[i]!,
          strKey,
          value: serializeFast(softDeleted as JsonValue),
          columns: isSchema
            ? (entry as unknown as { columns: Record<string, unknown> }).columns
            : undefined,
          ttlMs: ttlFromExpiry(entry.expiresAt),
          rawVal: softDeleted as Value,
        });
      }

      if (toMark.length > 0) {
        if (schema) {
          const schemaItems = toMark.map((m) => ({
            key: m.key,
            value: m.value,
            columns: m.columns!,
            ttlMs: m.ttlMs,
          }));
          if (schema.setRecords) await schema.setRecords(schemaItems);
          else {
            for (const item of schemaItems) {
              await schema.setRecord(item.key, item.value, item.columns, item.ttlMs);
            }
          }
        } else {
          const kvItems = toMark.map((m) => ({
            key: String(m.key),
            value: m.value,
            ttlMs: m.ttlMs,
          }));
          if (driver!.setMany) await driver!.setMany(kvItems);
          else {
            for (const item of kvItems) await driver!.set(item.key, item.value, item.ttlMs);
          }
        }
        await this.syncCacheBatch(
          toMark.map((item) => ({ cKey: item.cKey, value: item.rawVal, ttlMs: item.ttlMs })),
        );
        await this.invalidateQueryCache();
        for (const item of toMark) this.notifyWatch(item.strKey, undefined, "delete");
      }

      this.deps.metrics?.recordDelete(performance.now() - start, toMark.length > 0, undefined, this.namespace, "deleteMany");
      return toMark.length;
    }

    const schema = await this.schemaDriver();
    const strKeys = uniqueKeys.map(String);
    for (const sk of strKeys) this.bumpKeyMutation(sk);
    let count = 0;
    if (schema) {
      if (!schema.deleteRecords) {
        for (const key of uniqueKeys) if (await this.delete(key)) count++;
        return count;
      }
      count = await schema.deleteRecords(uniqueKeys);
      await this.syncCacheBatch(
        strKeys.map((sk) => ({ cKey: this.cacheKey(sk, true), value: undefined })),
      );
    } else {
      const driver = await this.deps.getDriver();
      const physicalKeys = strKeys.map((sk) => toPhysicalKey(this.deps.scope, sk));
      count = driver.deleteMany
        ? await driver.deleteMany(physicalKeys)
        : await physicalKeys.reduce(
            async (acc, key) => (await acc) + ((await driver.delete(key)) ? 1 : 0),
            Promise.resolve(0),
          );
      await this.syncCacheBatch(
        physicalKeys.map((pk) => ({ cKey: pk, value: undefined })),
      );
    }

    if (count > 0) {
      await this.invalidateQueryCache();
      for (const sk of strKeys) this.notifyWatch(sk, undefined, "delete");
    }
    this.deps.metrics?.recordDelete(performance.now() - start, count > 0, undefined, this.namespace, "deleteMany");
    return count;
  }

  async getByPrefix(prefix: string): Promise<{ key: string; value: Value }[]> {
    await this.flushPendingBatchIfAny();
    if (await this.schemaDriver()) {
      throw new KvdbError(
        "UNSUPPORTED",
        "Prefix scan operations (getByPrefix) are not supported on physical schema tables; use find() instead.",
      );
    }
    const driver = await this.deps.getDriver();
    const entries = await driver.getByPrefix(toPhysicalPrefix(this.deps.scope, prefix));
    const mapped = entries.map((entry) => ({
      key: toUserKey(this.deps.scope, entry.key),
      value: deserialize<Value>(entry.value),
    }));
    const live = this.softDeleteEnabled
      ? mapped.filter((item) => !isSoftDeletedValue(item.value))
      : mapped;
    return this.applyAfterReadRows(live);
  }

  async deleteByPrefix(prefix: string): Promise<number> {
    await this.flushPendingBatchIfAny();
    if (await this.schemaDriver()) {
      throw new KvdbError(
        "UNSUPPORTED",
        "Prefix scan operations (deleteByPrefix) are not supported on physical schema tables; use find() instead.",
      );
    }
    if (this.softDeleteEnabled) {
      const live = await this.getByPrefix(prefix);
      return live.length === 0 ? 0 : this.deleteMany(live.map((item) => item.key));
    }
    const driver = await this.deps.getDriver();
    this.bumpAllMutations();
    const physicalPrefix = toPhysicalPrefix(this.deps.scope, prefix);
    const count = await driver.deleteByPrefix(physicalPrefix);
    if (count > 0) {
      if (this.deps.cache) await this.deps.cache.deleteByPrefix(physicalPrefix);
      await this.invalidateQueryCache();
    }
    return count;
  }

  /** Return query execution diagnostics without scanning stored rows. */
  async explain(query: FindQuery = {}): Promise<QueryExplainResult> {
    const driver = await this.deps.getDriver();
    const schema = await this.schemaDriver();
    return buildExplainResult({
      driver,
      namespace: this.namespace,
      schemaName: this.deps.schemaName,
      schema: schema?.schema,
      softDeleteEnabled: this.softDeleteEnabled,
      query,
      queryCacheEnabled: this.queryCacheEnabled,
      cacheAvailable: Boolean(this.deps.cache),
      inTransaction: this.inTransaction,
      pendingBatchCount: this.writeBatcher?.pendingCount ?? 0,
      isFlushingNow: this.writeBatcher?.isFlushingNow ?? false,
    });
  }

  private async *streamRawEntries(
    query: FindQuery = {},
  ): AsyncGenerator<PhysicalRecord<Columns, Value>, void, unknown> {
    await this.flushPendingBatchIfAny();
    const selectPaths = parseSelectPaths(query.select);
    const filterSoftDeleted = this.softDeleteEnabled && !query.includeDeleted;
    const needsPostPagination =
      filterSoftDeleted && (query.limit !== undefined || query.offset !== undefined);
    const effectiveQuery = needsPostPagination
      ? {
          where: query.where,
          columns: query.columns,
          sort: query.sort,
          includeDeleted: query.includeDeleted,
          select: query.select,
          yieldEvery: query.yieldEvery,
        }
      : query;
    const offset = needsPostPagination ? (query.offset ?? 0) : 0;
    const limit = needsPostPagination ? query.limit : undefined;
    let skipped = 0;
    let yielded = 0;

    const schema = await this.schemaDriver();
    if (schema) {
      const { whereNode, findOpts } = await prepareSchemaQuery(
        effectiveQuery,
        schema.schema,
        this.softDeleteEnabled,
        this.namespace,
        this.deps.hooks,
      );
      const iterable = schema.findCursor
        ? schema.findCursor(whereNode, findOpts)
        : await schema.find(whereNode, findOpts);
      for await (const row of iterable) {
        const val = deserialize<Value>(row.value);
        if (filterSoftDeleted && isSoftDeletedValue(val)) continue;
        if (needsPostPagination && skipped < offset) {
          skipped++;
          continue;
        }
        yield {
          key: row.key as any,
          columns: row.columns as Partial<Columns>,
          keys: row.columns as Partial<Columns>,
          value: projectValue(val, selectPaths),
        };
        if (needsPostPagination) {
          yielded++;
          if (limit !== undefined && yielded >= limit) break;
        }
      }
      if (this.deps.hooks.has("afterQuery")) {
        await this.deps.hooks.run("afterQuery", {
          namespace: this.namespace,
          where: whereNode,
          options: findOpts,
        });
      }
      return;
    }

    const driver = await this.deps.getDriver();
    const parsed = await prepareKvQuery(
      effectiveQuery,
      this.softDeleteEnabled,
      this.namespace,
      this.deps.hooks,
    );
    const prefix = namespacePrefix(this.deps.scope);
    const iterable = driver.findCursor
      ? driver.findCursor(parsed.where, parsed.options, prefix)
      : await driver.find(parsed.where, parsed.options, prefix);
    for await (const entry of iterable) {
      const val = deserialize<Value>(entry.value);
      if (filterSoftDeleted && isSoftDeletedValue(val)) continue;
      if (needsPostPagination && skipped < offset) {
        skipped++;
        continue;
      }
      yield {
        key: toUserKey(this.deps.scope, entry.key) as any,
        columns: {} as Partial<Columns>,
        keys: {} as Partial<Columns>,
        value: projectValue(val, selectPaths),
      };
      if (needsPostPagination) {
        yielded++;
        if (limit !== undefined && yielded >= limit) break;
      }
    }
    if (this.deps.hooks.has("afterQuery")) {
      await this.deps.hooks.run("afterQuery", parsed);
    }
  }

  private async runRawQuery(query: FindQuery): Promise<PhysicalRecord<Columns, Value>[]> {
    const selectPaths = parseSelectPaths(query.select);
    const filterSoftDeleted = this.softDeleteEnabled && !query.includeDeleted;
    const needsPostPagination =
      filterSoftDeleted && (query.limit !== undefined || query.offset !== undefined);

    if (needsPostPagination) {
      const collected: PhysicalRecord<Columns, Value>[] = [];
      for await (const rec of this.streamRawEntries(query)) collected.push(rec);
      return collected;
    }

    const schema = await this.schemaDriver();
    let records: PhysicalRecord<Columns, Value>[];
    if (schema) {
      const { whereNode, findOpts } = await prepareSchemaQuery(
        query,
        schema.schema,
        this.softDeleteEnabled,
        this.namespace,
        this.deps.hooks,
      );
      const rows = await schema.find(whereNode, findOpts);
      if (this.deps.hooks.has("afterQuery")) {
        await this.deps.hooks.run("afterQuery", {
          namespace: this.namespace,
          where: whereNode,
          options: findOpts,
        });
      }
      records = rows.map((row) => ({
        key: row.key as any,
        columns: row.columns as Partial<Columns>,
        keys: row.columns as Partial<Columns>,
        value: deserialize<Value>(row.value),
      }));
    } else {
      const driver = await this.deps.getDriver();
      const parsed = await prepareKvQuery(
        query,
        this.softDeleteEnabled,
        this.namespace,
        this.deps.hooks,
      );
      const entries = await driver.find(
        parsed.where,
        parsed.options,
        namespacePrefix(this.deps.scope),
      );
      if (this.deps.hooks.has("afterQuery")) {
        await this.deps.hooks.run("afterQuery", parsed);
      }
      if (this.deps.autoIndex && driver.capabilities.jsonQuery !== "none") {
        const paths = collectFieldPaths(parsed.where, parsed.options?.sort);
        const scopedPaths = paths.map((path) => `${this.namespace}::${path}`);
        const toIndex = this.deps.autoIndex.record(scopedPaths);
        if (toIndex.length > 0) {
          void Promise.all(
            toIndex.map((scopedPath) => {
              const path = scopedPath.slice(this.namespace.length + 2);
              return Promise.resolve(driver.ensureIndex(path)).catch(() => {
                this.deps.autoIndex?.release(scopedPath);
              });
            }),
          );
        }
      }
      records = entries.map((entry) => ({
        key: toUserKey(this.deps.scope, entry.key) as any,
        columns: {} as Partial<Columns>,
        keys: {} as Partial<Columns>,
        value: deserialize<Value>(entry.value),
      }));
    }

    if (filterSoftDeleted) {
      records = records.filter((rec) => !isSoftDeletedValue(rec.value));
    }
    if (selectPaths) {
      records = records.map((rec) => ({ ...rec, value: projectValue(rec.value, selectPaths) }));
    }
    return records;
  }

  private async runCachedQuery<T extends { key: string | number; value: Value }>(
    kind: "find" | "records",
    query: FindQuery,
    fetchRaw: () => Promise<T[]>,
  ): Promise<T[]> {
    const start = performance.now();
    await this.flushPendingBatchIfAny();
    const qKey = await this.queryCacheKey(kind, query);

    if (qKey && this.deps.cache) {
      const cached = await this.deps.cache.get<T[]>(qKey);
      if (cached !== undefined) {
        this.deps.metrics?.recordCache(true);
        const out = await this.applyAfterReadRows(cached);
        this.deps.metrics?.recordRead(performance.now() - start, out.length > 0, undefined, this.namespace, kind);
        return out;
      }
      this.deps.metrics?.recordCache(false);
    }

    const raw = await fetchRaw();
    if (qKey && this.deps.cache) {
      await this.deps.cache.set(qKey, raw, this.queryCacheTtlMs);
    }
    const finalResult = await this.applyAfterReadRows(raw);
    this.deps.metrics?.recordRead(performance.now() - start, finalResult.length > 0, undefined, this.namespace, kind);
    return finalResult;
  }

  private async flushBatchedReadMetrics(
    kind: "read" | "write" | "delete",
    startMs: number,
    success: boolean,
    key?: string,
    op?: string,
  ): Promise<void> {
    if (!this.deps.metrics) return;
    const elapsed = performance.now() - startMs;
    if (kind === "read") {
      this.deps.metrics.recordRead(elapsed, success, key, this.namespace, op);
    } else if (kind === "write") {
      this.deps.metrics.recordWrite(elapsed, success, key, this.namespace, op);
    } else {
      this.deps.metrics.recordDelete(elapsed, success, key, this.namespace, op);
    }
  }

  /**
   * Read a key, throwing `KvdbNotFoundError` (or custom error) when missing or expired.
   */
  async getOrThrow(
    key: string | number,
    errorOrMessage?: string | (() => Error),
  ): Promise<Value> {
    const value = await this.get(key);
    if (value === undefined) {
      if (typeof errorOrMessage === "function") {
        throw errorOrMessage();
      }
      throw new KvdbNotFoundError(
        errorOrMessage ?? `Key "${String(key)}" not found in table "${this.namespace}"`,
      );
    }
    return value;
  }

  /**
   * Read-through loader with in-process Singleflight deduplication: concurrent callers
   * for the same missing key share a single `factory()` invocation and populate cache/DB once.
   */
  async getOrSet(
    key: string | number,
    factory: () => Value | Promise<Value>,
    options: SetOptions<Columns> = {},
  ): Promise<Value> {
    assertPrimitiveKey(key);
    const existing = await this.get(key, { skipCache: options.skipCache });
    if (existing !== undefined) {
      return existing;
    }

    const strKey = String(key);
    const inFlight = this.inFlightGetOrSet.get(strKey);
    if (inFlight) {
      return inFlight;
    }

    const task = (async (): Promise<Value> => {
      const doubleChecked = await this.get(key, { skipCache: options.skipCache });
      if (doubleChecked !== undefined) {
        return doubleChecked;
      }
      const produced = await factory();
      await this.set(key, produced, options);
      return produced;
    })();

    this.inFlightGetOrSet.set(strKey, task);
    try {
      return await task;
    } finally {
      this.inFlightGetOrSet.delete(strKey);
    }
  }

  /**
   * Atomically set a key only if it does not currently exist (or is expired/soft-deleted).
   * Returns `true` if inserted, `false` if an existing entry already exists.
   */
  private async trySetIfAbsent(
    key: string | number,
    value: Value,
    options: SetOptions<Columns> = {},
  ): Promise<{ inserted: boolean; value?: Value }> {
    assertPrimitiveKey(key);
    try {
      const written = await this.update(
        key,
        (curr) => {
          if (curr !== undefined) {
            throw new Error("__KVDB_SET_IF_ABSENT_EXISTS__");
          }
          return value;
        },
        { ...options, upsert: true },
      );
      return { inserted: true, value: written };
    } catch (err: any) {
      if (err?.message === "__KVDB_SET_IF_ABSENT_EXISTS__") {
        return { inserted: false };
      }
      throw err;
    }
  }

  /**
   * Atomically set a key only if it does not currently exist (or is expired/soft-deleted).
   * Returns `true` if inserted, `false` if an existing entry already exists.
   */
  async setIfAbsent(
    key: string | number,
    value: Value,
    options: SetOptions<Columns> = {},
  ): Promise<boolean> {
    const res = await this.trySetIfAbsent(key, value, options);
    return res.inserted;
  }

  /**
   * Insert a new record without requiring a separate key argument when using Schema Tables or UUID IDs.
   * Extracts `value[primaryKey]` if present, or generates a UUID for string primary keys.
   * Throws `KvdbConflictError` if the target key already exists.
   */
  async insert(
    value: Value,
    options: InsertOptions<Columns> = {},
  ): Promise<{ key: string | number; value: Value; columns: Partial<Columns> }> {
    const schemaDriver = await this.schemaDriver();
    const activeSchema = schemaDriver?.schema ?? this.deps.schema;
    let targetKey: string | number;

    if (options.key !== undefined) {
      assertPrimitiveKey(options.key);
      targetKey = options.key;
    } else if (activeSchema) {
      const pkName = activeSchema.primaryKey?.name ?? "key";
      const pkType = activeSchema.primaryKey?.type ?? "string";
      const candidate =
        isPlainObject(value) && Object.hasOwn(value, pkName) ? value[pkName] : undefined;

      if (pkType === "integer") {
        if (typeof candidate !== "number" || !Number.isSafeInteger(candidate)) {
          throw new KvdbSchemaError(
            `insert() requires an integer primary key "${pkName}" via options.key or value.${pkName}`,
          );
        }
        targetKey = candidate;
      } else {
        targetKey =
          typeof candidate === "string" && candidate.length > 0 ? candidate : randomUUID();
      }
    } else {
      targetKey = randomUUID();
    }

    const { key: _ignoredKey, ...setOpts } = options;
    const outcome = await this.trySetIfAbsent(targetKey, value, setOpts);
    if (!outcome.inserted) {
      throw new KvdbConflictError(
        `Key "${String(targetKey)}" already exists in table "${this.namespace}"`,
      );
    }

    const finalVal = outcome.value as Value;
    const explicitKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
    const cols = activeSchema
      ? (validateColumnValues(
          activeSchema,
          resolveSchemaKeysForSet(
            activeSchema,
            finalVal,
            explicitKeys,
            options.autoSyncKeys !== false,
            value,
          ),
        ) as Partial<Columns>)
      : ({} as Partial<Columns>);
    return { key: targetKey, value: finalVal, columns: cols };
  }

  /**
   * Shallow-merge a partial object into an existing record (respecting prototype-pollution guards).
   */
  async patch(
    key: string | number,
    partial: Partial<Value>,
    options: UpdateOptions<Columns, Value> = {},
  ): Promise<Value> {
    return this.update(key, partial as UpdatePatch<Value>, options);
  }

  /**
   * Update multiple keys with bounded concurrency, preserving input order and per-key locking.
   */
  async updateMany(
    updates: Array<{
      key: string | number;
      patch: UpdatePatch<Value>;
      options?: UpdateOptions<Columns, Value>;
    }>,
    options: { concurrency?: number } = {},
  ): Promise<Value[]> {
    if (updates.length === 0) return [];
    const rawConc =
      options.concurrency !== undefined && Number.isFinite(options.concurrency)
        ? Math.floor(options.concurrency)
        : 8;
    const concurrency = Math.max(1, Math.min(32, rawConc));
    const results: Value[] = new Array(updates.length);
    let nextIdx = 0;

    const workers = Array.from({ length: Math.min(concurrency, updates.length) }, async () => {
      while (true) {
        const idx = nextIdx++;
        if (idx >= updates.length) break;
        const item = updates[idx]!;
        results[idx] = await this.update(item.key, item.patch, item.options);
      }
    });
    await Promise.all(workers);
    return results;
  }

  /**
   * Stream records matching `where` in batches and update each atomically.
   * Returns total number of updated records (skipping records deleted concurrently).
   */
  async updateWhere(
    where: Record<string, unknown>,
    mutator: (current: Value, key: string) => Value,
    options: { limit?: number; batchSize?: number; columns?: Record<string, unknown>; includeDeleted?: boolean } = {},
  ): Promise<number> {
    const start = performance.now();
    const rawBatch =
      options.batchSize !== undefined && Number.isFinite(options.batchSize)
        ? Math.floor(options.batchSize)
        : 100;
    const batchSize = Math.max(1, Math.min(500, rawBatch));
    let updatedCount = 0;
    const keys: string[] = [];

    for await (const entry of this.findCursor({
      where,
      columns: options.columns,
      limit: options.limit,
      includeDeleted: options.includeDeleted,
    })) {
      keys.push(entry.key);
    }

    for (let i = 0; i < keys.length; i += batchSize) {
      const slice = keys.slice(i, i + batchSize);
      const outcomes = await Promise.all(
        slice.map(async (k) => {
          try {
            await this.update(k, (curr) => {
              if (curr === undefined) {
                throw new Error("__KVDB_UPDATE_WHERE_MISSING__");
              }
              return mutator(curr, k);
            });
            return 1;
          } catch (err: any) {
            if (err?.message === "__KVDB_UPDATE_WHERE_MISSING__") return 0;
            if (err instanceof KvdbError && err.code === "QUERY" && err.message.includes("does not exist")) {
              return 0;
            }
            throw err;
          }
        }),
      );
      for (const n of outcomes) updatedCount += n;
    }

    await this.flushBatchedReadMetrics("write", start, updatedCount > 0, undefined, "updateWhere");
    return updatedCount;
  }

  /**
   * Stream keys matching `where` and delete them in chunks. Supports `hard: true` with softDelete.
   */
  async deleteWhere(
    where: Record<string, unknown>,
    options: { limit?: number; batchSize?: number; columns?: Record<string, unknown>; hard?: boolean } = {},
  ): Promise<number> {
    const start = performance.now();
    const rawBatch =
      options.batchSize !== undefined && Number.isFinite(options.batchSize)
        ? Math.floor(options.batchSize)
        : 200;
    const batchSize = Math.max(1, Math.min(500, rawBatch));
    const targetKeys: string[] = [];
    const minimalSelect = !this.deps.hooks.has("afterRead")
      ? this.softDeleteEnabled
        ? ["_deletedAt"]
        : ["_id"]
      : undefined;
    for await (const entry of this.findCursor({
      where,
      columns: options.columns,
      limit: options.limit,
      includeDeleted: Boolean(options.hard),
      select: minimalSelect,
    })) {
      targetKeys.push(entry.key);
    }

    let deletedTotal = 0;
    for (let i = 0; i < targetKeys.length; i += batchSize) {
      const batch = targetKeys.slice(i, i + batchSize);
      if (options.hard && this.softDeleteEnabled) {
        const counts = await Promise.all(batch.map((k) => this.hardDelete(k)));
        for (const ok of counts) if (ok) deletedTotal++;
      } else {
        deletedTotal += await this.deleteMany(batch);
      }
    }

    await this.flushBatchedReadMetrics("delete", start, deletedTotal > 0, undefined, "deleteWhere");
    return deletedTotal;
  }

  /** Return the first matching entry or `undefined`. */
  async findOne(query: FindQuery = {}): Promise<{ key: string; value: Value } | undefined> {
    const rows = await this.find({ ...query, limit: 1 });
    return rows[0];
  }

  /** Return the first matching physical schema record or `undefined`. */
  async findOneRecord(query: FindQuery = {}): Promise<PhysicalRecord<Columns, Value> | undefined> {
    const rows = await this.findRecords({ ...query, limit: 1 });
    return rows[0];
  }

  /**
   * Execute a standard page-based query returning items together with total counts and page flags.
   */
  async paginate(query: PaginateQuery = {}): Promise<PaginatedResult<Value>> {
    const page = query.page ?? 1;
    const pageSize = query.pageSize ?? 20;
    if (!Number.isSafeInteger(page) || page < 1) {
      throw new KvdbError("CONFIG", `paginate page must be an integer >= 1, got ${page}`, {
        detailCode: "VALIDATION",
      });
    }
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1000) {
      throw new KvdbError("CONFIG", `paginate pageSize must be between 1 and 1000, got ${pageSize}`, {
        detailCode: "VALIDATION",
      });
    }

    const { page: _p, pageSize: _ps, limit: _l, offset: _o, ...baseQuery } = query;
    const [total, items] = await Promise.all([
      this.count({
        where: baseQuery.where,
        columns: baseQuery.columns,
        includeDeleted: baseQuery.includeDeleted,
      }),
      this.find({
        ...baseQuery,
        limit: pageSize,
        offset: (page - 1) * pageSize,
      }),
    ]);

    const totalPages = total === 0 ? 0 : Math.ceil(total / pageSize);
    return {
      items,
      total,
      page,
      pageSize,
      totalPages,
      hasNext: page < totalPages,
      hasPrev: page > 1,
    };
  }

  /**
   * Unified streaming prefix scan across both basic KV tables and physical Schema tables.
   */
  async *scan(
    prefix?: string,
    options: { includeDeleted?: boolean } = {},
  ): AsyncGenerator<{ key: string; value: Value }, void, unknown> {
    await this.flushPendingBatchIfAny();
    const schema = await this.schemaDriver();
    const hasAfterRead = this.deps.hooks.has("afterRead");
    if (schema) {
      const iter = this.findCursor({ includeDeleted: options.includeDeleted });
      for await (const row of iter) {
        if (prefix && !row.key.startsWith(prefix)) continue;
        yield row;
      }
      return;
    }

    const driver = await this.deps.getDriver();
    if (!driver.iterator) {
      for await (const row of this.findCursor({ includeDeleted: options.includeDeleted })) {
        if (prefix && !row.key.startsWith(prefix)) continue;
        yield row;
      }
      return;
    }

    const physPrefix = toPhysicalPrefix(this.deps.scope, prefix ?? "");
    const now = Date.now();
    for await (const [physKey, entry] of driver.iterator(physPrefix)) {
      if (entry.expiresAt !== undefined && entry.expiresAt <= now) continue;
      const userKey = toUserKey(this.deps.scope, physKey);
      if (userKey.startsWith("_qce:") || userKey.startsWith("__kvdb_")) continue;
      const parsed = deserialize<Value>(entry.value);
      if (this.softDeleteEnabled && !options.includeDeleted && isSoftDeletedValue(parsed)) continue;
      const finalVal = hasAfterRead ? ((await this.applyAfterReadValue(userKey, parsed)) as Value) : parsed;
      yield { key: userKey, value: finalVal };
    }
  }

  /**
   * Stream all active keys (optionally filtered by prefix) across KV and Schema tables.
   */
  async *keys(
    prefix?: string,
    options: { includeDeleted?: boolean } = {},
  ): AsyncGenerator<string, void, unknown> {
    await this.flushPendingBatchIfAny();
    const schema = await this.schemaDriver();
    if (!schema && !this.softDeleteEnabled) {
      const driver = await this.deps.getDriver();
      if (driver.iterator) {
        const physPrefix = toPhysicalPrefix(this.deps.scope, prefix ?? "");
        const now = Date.now();
        for await (const [physKey, entry] of driver.iterator(physPrefix)) {
          if (entry.expiresAt !== undefined && entry.expiresAt <= now) continue;
          const userKey = toUserKey(this.deps.scope, physKey);
          if (userKey.startsWith("_qce:") || userKey.startsWith("__kvdb_")) continue;
          yield userKey;
        }
        return;
      }
    }
    for await (const entry of this.scan(prefix, options)) {
      yield entry.key;
    }
  }

  async find(query: FindQuery = {}): Promise<{ key: string; value: Value }[]> {
    return this.runCachedQuery("find", query, async () =>
      (await this.runRawQuery(query)).map((rec) => ({
        key: String(rec.key),
        value: rec.value,
      })),
    );
  }

  /** Stream matching entries using an async generator (constant O(1) heap memory). */
  async *findCursor(
    query: FindQuery = {},
  ): AsyncGenerator<{ key: string; value: Value }, void, unknown> {
    const hasAfterRead = this.deps.hooks.has("afterRead");
    for await (const rec of this.streamRawEntries(query)) {
      const key = String(rec.key);
      const value = hasAfterRead ? ((await this.applyAfterReadValue(key, rec.value)) as Value) : rec.value;
      yield { key, value };
    }
  }

  /** Count records matching a query filter with native database-level aggregation. */
  async count(query: FindQuery = {}): Promise<number> {
    const start = performance.now();
    await this.flushPendingBatchIfAny();
    const qKey = await this.queryCacheKey("count", query);

    if (qKey && this.deps.cache) {
      const cached = await this.deps.cache.get<number>(qKey);
      if (cached !== undefined) {
        this.deps.metrics?.recordCache(true);
        this.deps.metrics?.recordRead(performance.now() - start, true, undefined, this.namespace, "count");
        return cached;
      }
      this.deps.metrics?.recordCache(false);
    }

    let total = 0;
    if (this.softDeleteEnabled && !query.includeDeleted) {
      for await (const _item of this.streamRawEntries({
        where: query.where,
        columns: query.columns,
        includeDeleted: false,
        select: ["_deletedAt"],
      })) {
        total++;
      }
    } else {
      const schema = await this.schemaDriver();
      if (schema) {
        const { whereNode } = await prepareSchemaQuery(
          query,
          schema.schema,
          this.softDeleteEnabled,
          this.namespace,
          this.deps.hooks,
        );
        total = schema.count
          ? await schema.count(whereNode)
          : (await schema.find(whereNode)).length;
      } else {
        const driver = await this.deps.getDriver();
        const parsed = await prepareKvQuery(
          query,
          this.softDeleteEnabled,
          this.namespace,
          this.deps.hooks,
        );
        total = driver.count
          ? await driver.count(parsed.where, namespacePrefix(this.deps.scope))
          : (await driver.find(parsed.where, undefined, namespacePrefix(this.deps.scope))).length;
      }
    }

    if (qKey && this.deps.cache) {
      await this.deps.cache.set(qKey, total, this.queryCacheTtlMs);
    }
    this.deps.metrics?.recordRead(performance.now() - start, true, undefined, this.namespace, "count");
    return total;
  }

  async findRecords(query: FindQuery = {}): Promise<PhysicalRecord<Columns, Value>[]> {
    return this.runCachedQuery("records", query, () => this.runRawQuery(query));
  }

  /** Stream matching physical records using an async generator (constant O(1) heap memory). */
  async *findRecordsCursor(
    query: FindQuery = {},
  ): AsyncGenerator<PhysicalRecord<Columns, Value>, void, unknown> {
    const hasAfterRead = this.deps.hooks.has("afterRead");
    for await (const rec of this.streamRawEntries(query)) {
      if (hasAfterRead) {
        const val = await this.applyAfterReadValue(String(rec.key), rec.value);
        yield { ...rec, value: val as Value };
      } else {
        yield rec;
      }
    }
  }

  async getRecord(key: string | number): Promise<PhysicalRecord<Columns, Value> | undefined> {
    assertPrimitiveKey(key);
    const strKey = String(key);
    if (this.activeUpdates.has(strKey)) await this.awaitActiveUpdatesForKeys([key]);
    await this.flushPendingBatchIfAny();
    const schema = await this.schemaDriver();
    if (!schema) {
      const value = await this.get(key);
      return value === undefined
        ? undefined
        : {
            key: key as any,
            columns: {} as Partial<Columns>,
            keys: {} as Partial<Columns>,
            value,
          };
    }
    if (this.deps.hooks.has("beforeRead")) {
      await this.deps.hooks.run("beforeRead", {
        namespace: this.namespace,
        key: strKey,
        value: undefined,
      });
    }
    const record = await schema.getRecord(key);
    if (!record) return undefined;
    const rawVal = deserialize<Value>(record.value);
    if (this.softDeleteEnabled && isSoftDeletedValue(rawVal)) return undefined;
    return {
      key: record.key as any,
      columns: record.columns as Partial<Columns>,
      keys: record.columns as Partial<Columns>,
      value: (await this.applyAfterReadValue(String(record.key), rawVal)) as Value,
    };
  }

  /** Fast O(1) point lookup by any indexed secondary key. */
  async getBy(
    keyName: string,
    keyValue: unknown,
  ): Promise<PhysicalRecord<Columns, Value> | undefined> {
    if (this.activeUpdates.size > 0) {
      await Promise.allSettled(Array.from(this.activeUpdates.values()));
    }
    await this.flushPendingBatchIfAny();
    const schema = await this.schemaDriver();
    if (!schema) {
      throw new KvdbError(
        "UNSUPPORTED",
        `Cannot getBy on table "${this.deps.schemaName ?? this.namespace}": not a physical schema table`,
      );
    }
    if (!schema.getRecordByKey) {
      throw new KvdbError("UNSUPPORTED", "Driver does not support getRecordByKey");
    }
    if (this.deps.hooks.has("beforeRead")) {
      await this.deps.hooks.run("beforeRead", {
        namespace: this.namespace,
        key: `${keyName}:${String(keyValue)}`,
        value: undefined,
      });
    }
    const record = await schema.getRecordByKey(keyName, keyValue);
    if (!record) return undefined;
    const rawVal = deserialize<Value>(record.value);
    if (this.softDeleteEnabled && isSoftDeletedValue(rawVal)) return undefined;
    return {
      key: record.key as any,
      columns: record.columns as Partial<Columns>,
      keys: record.columns as Partial<Columns>,
      value: (await this.applyAfterReadValue(String(record.key), rawVal)) as Value,
    };
  }

  async ensureIndex(jsonPath: string): Promise<void> {
    await (await this.deps.getDriver()).ensureIndex(jsonPath);
  }

  /** Dynamically add a secondary key to this table and evolve underlying physical schema. */
  async addKey(name: string, definition: KeyDefinition): Promise<void> {
    await this.flushPendingBatchIfAny();
    const schemaDriver = await this.schemaDriver();
    if (!schemaDriver) {
      throw new KvdbError(
        "UNSUPPORTED",
        `Cannot add key "${name}": table "${this.deps.schemaName ?? this.namespace}" is not a physical schema table`,
      );
    }
    if (!schemaDriver.addKey) {
      throw new KvdbError("UNSUPPORTED", "Driver does not support dynamic key addition");
    }
    await schemaDriver.addKey(name, definition);
    this.deps.schema = schemaDriver.schema;
    await this.invalidateQueryCache();
  }

  /** Dynamically add an index to this table. */
  async addIndex(definition: TableIndexDefinition | MultiKeyIndexDefinition): Promise<void> {
    await this.flushPendingBatchIfAny();
    const schemaDriver = await this.schemaDriver();
    if (!schemaDriver) {
      throw new KvdbError(
        "UNSUPPORTED",
        `Cannot add index: table "${this.deps.schemaName ?? this.namespace}" is not a physical schema table`,
      );
    }
    if (!schemaDriver.addIndex) {
      throw new KvdbError("UNSUPPORTED", "Driver does not support dynamic index addition");
    }
    await schemaDriver.addIndex(definition);
    this.deps.schema = schemaDriver.schema;
  }

  /**
   * Atomically increment a numeric value or nested JSON property.
   * If the key does not exist, starts from `default + amount` (default starts at 0).
   */
  async increment(
    key: string | number,
    amount: number = 1,
    options: { path?: string; ttlMs?: number; default?: number } = {},
  ): Promise<number> {
    if (typeof amount !== "number" || !Number.isFinite(amount)) {
      throw new KvdbError("QUERY", "Increment amount must be a finite number");
    }
    const initial = options.default ?? 0;
    let finalValue = 0;

    let pathSegments: string[] | undefined;
    if (options.path) {
      pathSegments = parsePath(options.path).segments.map((seg) => {
        const segKey = "index" in seg ? String(seg.index) : seg.key;
        if (segKey === "__proto__" || segKey === "constructor" || segKey === "prototype") {
          throw new KvdbError(
            "CONFIG",
            `Invalid path segment "${segKey}": prototype pollution prevention`,
          );
        }
        return segKey;
      });
    }

    const toNum = (raw: unknown): number => {
      if (typeof raw === "number") return Number.isFinite(raw) ? raw : initial;
      if (typeof raw === "string" && raw.trim() !== "") {
        const n = Number(raw);
        return Number.isFinite(n) ? n : initial;
      }
      return initial;
    };

    await this.update(
      key,
      (curr: any) => {
        if (pathSegments && pathSegments.length > 0) {
          const obj = curr && typeof curr === "object" && !Array.isArray(curr) ? { ...curr } : {};
          let target = obj;
          for (let i = 0; i < pathSegments.length - 1; i++) {
            const seg = pathSegments[i]!;
            const existing = target[seg];
            target[seg] =
              !existing || typeof existing !== "object"
                ? {}
                : Array.isArray(existing)
                  ? [...existing]
                  : { ...existing };
            target = target[seg];
          }
          const lastSeg = pathSegments[pathSegments.length - 1]!;
          const currentNum = toNum(target[lastSeg]);
          finalValue = currentNum + amount;
          target[lastSeg] = finalValue;
          return obj as Value;
        }
        const currentNum = curr === undefined ? initial : toNum(curr);
        finalValue = currentNum + amount;
        return finalValue as unknown as Value;
      },
      { upsert: true, ttlMs: options.ttlMs, default: (options.path ? {} : initial) as any },
    );

    return finalValue;
  }

  /** Atomically decrement a numeric value or nested JSON property. */
  async decrement(
    key: string | number,
    amount: number = 1,
    options: { path?: string; ttlMs?: number; default?: number } = {},
  ): Promise<number> {
    return this.increment(key, -amount, options);
  }

  /** Return a standards-compliant Keyv / Cache-Manager storage adapter view of this table. */
  asKeyv(): KeyvStoreAdapter<Value> {
    return createKeyvAdapter(this);
  }

  /** Listen to real-time mutations on a specific key or "*" for all keys in this table. */
  async watch(
    key: string,
    handler: (event: TableWatchEvent<Value>) => void | Promise<void>,
  ): Promise<Subscription> {
    const ps = this.deps.getPubSub?.(true);
    if (!ps) throw new KvdbError("UNSUPPORTED", "PubSub is not enabled on this KVDB instance.");
    const channel =
      key === "*" ? `_watch:${this.namespace}:*` : `_watch:${this.namespace}:${key}`;
    return ps.subscribe<TableWatchEvent<Value>>(channel, handler);
  }

  /** Write an arbitrarily large binary or string object chunked across standard KV records. */
  async putBlob(
    key: string,
    data: Buffer | Uint8Array | string,
    options?: BlobOptions,
  ): Promise<BlobMeta> {
    return BlobStorage.putBlob(this, key, data, options);
  }

  /** Stream an arbitrarily large payload into chunked storage without buffering the entire payload in RAM. */
  async putBlobStream(
    key: string,
    stream: AsyncIterable<Buffer | Uint8Array | string>,
    options?: BlobOptions,
  ): Promise<BlobMeta> {
    return BlobStorage.putBlobStream(this, key, stream, options);
  }

  /** Retrieve and reassemble all chunks of a large blob into a contiguous Buffer. */
  async getBlob(key: string): Promise<Buffer | undefined> {
    return BlobStorage.getBlob(this, key);
  }

  /** Stream chunks of a stored blob sequentially without buffering the entire blob in RAM. */
  getBlobStream(key: string): AsyncGenerator<Buffer, void, unknown> {
    return BlobStorage.getBlobStream(this, key);
  }

  /** Get metadata and chunk breakdown of a stored blob. */
  async getBlobMeta(key: string): Promise<BlobMeta | undefined> {
    return BlobStorage.getBlobMeta(this, key);
  }

  /** Delete a stored blob and all its slice chunks. */
  async deleteBlob(key: string): Promise<boolean> {
    return BlobStorage.deleteBlob(this, key);
  }
}
