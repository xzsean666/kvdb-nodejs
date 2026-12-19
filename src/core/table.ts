// Table / Namespace — the CRUD + Query facade users operate on (docs/SPEC.md §3-6).
//
// A Table owns no connection; it asks its parent KVDB for the (lazily connected)
// Driver on each call. Read/query, write/lifecycle, batch flushing, DX helpers,
// query diagnostics, and patch/TTL helpers live in sibling `table-*.ts` modules.

import { performance } from "node:perf_hooks";
import type { Driver, SchemaTableDriver } from "../drivers/types.js";
import type { Cache } from "../cache/cache.js";
import type { JsonValue } from "../types/json.js";
import { KvdbError, KvdbNotFoundError, KvdbSchemaError } from "./errors.js";
import { toPhysicalKey, type KeyScope } from "./key.js";
import { TableCacheCoordinator } from "./table-cache.js";
import type { HookRuntime } from "../plugins/runtime.js";
import type { AutoIndexManager } from "./auto-index.js";
import {
  normalizeTableSchema,
  type TableSchema,
  type MultiKeySchema,
  type PhysicalRecord,
  type KeyDefinition,
  type TableIndexDefinition,
  type MultiKeyIndexDefinition,
} from "./table-schema.js";
import { WriteBatcher, DEFAULT_AUTOBATCH_OPTIONS, type AutoBatchOptions } from "./batcher.js";
import { isSoftDeletedValue } from "./soft-delete.js";
import { createKeyvAdapter, type KeyvStoreAdapter } from "../adapters/keyv.js";
import { BlobStorage } from "../blob/blob.js";
import type { BlobMeta, BlobOptions } from "../blob/types.js";
import type { PubSubManager } from "../pubsub/pubsub.js";
import type { Subscription, TableWatchEvent } from "../pubsub/types.js";
import type { MetricsCollector } from "../metrics/metrics.js";
import type { FindQuery, QueryCacheOptions, QueryExplainResult } from "./table-query.js";
import type { InsertOptions, SetOptions, UpdateOptions, UpdatePatch } from "./table-mutations.js";
import { flushTableBatch } from "./table-batch.js";
import {
  runDeleteWhere, runIncrement, runKeys, runPaginate, runScan, runUpdateMany, runUpdateWhere,
  type PaginatedResult, type PaginateQuery, type TableDxHost,
} from "./table-dx.js";
import {
  runCount, runCountByColumn, runExists, runExplain, runFind, runFindCursor, runFindRecords,
  runFindRecordsCursor, runGet, runGetBy, runGetByPrefix, runGetMany, runGetRecord,
  type TableReadHost,
} from "./table-read.js";
import {
  isUpdateTargetMissingError, runGetOrSet, runInsert, runSet, runSetMany, runTrySetIfAbsent,
  runUpdate, runUpdateRecord, type TableWriteHost, type WriteEffectItem,
} from "./table-write.js";
import {
  runClear, runDelete, runDeleteByPrefix, runDeleteMany, runRestore,
} from "./table-delete.js";

export type {
  FindQuery, QueryExplainResult, QueryCacheOptions,
  InsertOptions, SetOptions, UpdateOptions, UpdatePatch,
  PaginateQuery, PaginatedResult,
};

export interface TableDependencies {
  /** Resolve the lazily-connected driver. */
  getDriver: () => Promise<Driver>;
  scope: KeyScope;
  /** Optional point-read cache shared from the KVDB instance. */
  cache?: Cache;
  /** Whether this table exclusively owns `cache` (and should close it on drop/shutdown). */
  ownsCache?: boolean;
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
  private readonly cacheCoord: TableCacheCoordinator<Value>;
  private readonly activeUpdates = new Map<string, Promise<unknown>>();
  private readonly inFlightGetOrSet = new Map<string, Promise<Value>>();
  private readonly readHost: TableReadHost<Value>;
  private readonly writeHost: TableWriteHost<Value>;
  private readonly dxHost: TableDxHost<Value, Columns>;
  private schemaDriverPromise: Promise<SchemaTableDriver | undefined> | undefined;
  private currentSchema: TableSchema | MultiKeySchema | undefined;

  constructor(private readonly deps: TableDependencies) {
    this.currentSchema = deps.schema ? cloneTableSchema(deps.schema) : undefined;
    this.cacheCoord = new TableCacheCoordinator<Value>({
      cache: deps.cache,
      ownsCache: deps.ownsCache,
      scope: deps.scope,
      schemaName: deps.schemaName,
      queryCache: deps.queryCache,
      isInTransaction: () => this.inTransaction,
      registerTxCacheInvalidation: deps.registerTxCacheInvalidation,
    });
    const opts = typeof deps.autoBatch === "boolean"
      ? (deps.autoBatch ? DEFAULT_AUTOBATCH_OPTIONS : undefined)
      : deps.autoBatch;
    if (opts) {
      this.autoBatchOptions = opts;
      this.writeBatcher = new WriteBatcher<Value>(
        async (payload) => flushTableBatch(
          {
            scope: this.deps.scope,
            namespace: this.namespace,
            cache: this.deps.cache,
            hooks: this.deps.hooks,
            writeBatcher: this.writeBatcher,
            autoBatchOptions: this.autoBatchOptions,
            cacheKey: (k, isSchema) => this.cacheCoord.cacheKey(k, isSchema),
            getDriver: () => this.deps.getDriver(),
            getSchemaDriver: () => this.schemaDriver(),
            invalidateQueryCache: () => this.cacheCoord.invalidateQueryCache(),
          },
          payload,
        ),
        opts,
      );
    }

    const baseHost = {
      scope: deps.scope,
      namespace: this.namespace,
      schemaName: deps.schemaName,
      cache: deps.cache,
      hooks: deps.hooks,
      metrics: deps.metrics,
      writeBatcher: this.writeBatcher,
      softDeleteEnabled: this.softDeleteEnabled,
      isInTransaction: () => this.inTransaction,
      getDriver: () => this.deps.getDriver(),
      schemaDriver: () => this.schemaDriver(),
      cacheKey: (key: string, isSchema: boolean) => this.cacheCoord.cacheKey(key, isSchema),
      hasActiveUpdate: (strKey: string) => this.activeUpdates.has(strKey),
      hasAnyActiveUpdate: () => this.activeUpdates.size > 0,
      awaitActiveUpdatesForKeys: (keys: readonly (string | number)[]) => this.awaitActiveUpdatesForKeys(keys),
      awaitAllActiveUpdates: () => this.awaitAllActiveUpdates(),
      flushPendingBatchIfAny: () => this.flushPendingBatchIfAny(),
    };
    this.readHost = {
      ...baseHost,
      cacheCoord: this.cacheCoord,
      autoIndex: deps.autoIndex,
      mutationToken: (strKey) => this.cacheCoord.mutationToken(strKey),
      applyAfterReadValue: (key, value) => this.applyAfterReadValue(key, value),
      applyAfterReadRows: (rows) => this.applyAfterReadRows(rows),
    };
    this.writeHost = {
      ...baseHost,
      getSchema: () => this.currentSchema,
      inFlightGetOrSet: this.inFlightGetOrSet,
      bumpKeyMutation: (strKey) => this.cacheCoord.bumpKeyMutation(strKey),
      bumpAllMutations: () => this.cacheCoord.bumpAllMutations(),
      mutationToken: (strKey) => this.cacheCoord.mutationToken(strKey),
      invalidateCachePrefix: (prefix) => this.cacheCoord.invalidateCachePrefix(prefix),
      syncCacheOnWrite: (cKey, value, ttlMs, skipCache) => this.cacheCoord.syncCacheOnWrite(cKey, value, ttlMs, skipCache),
      syncCacheBatch: (items) => this.cacheCoord.syncCacheBatch(items),
      invalidateQueryCache: () => this.cacheCoord.invalidateQueryCache(),
      invalidateAllTableCaches: (isSchema) => this.cacheCoord.invalidateAllTableCaches(isSchema),
      notifyWatch: (key, value, type) => this.notifyWatch(key, value, type),
      hasActivePubSub: () => Boolean(this.deps.getPubSub?.(false)),
      emitWriteEffects: (items) => this.emitWriteEffects(items),
      runWithActiveUpdateLock: (strKey, fn) => this.runWithActiveUpdateLock(strKey, fn),
      runWithActiveUpdateLocks: (strKeys, fn) => this.runWithActiveUpdateLocks(strKeys, fn),
      get: (key, options) => this.get(key, options),
      getByPrefix: (prefix) => this.getByPrefix(prefix),
    };
    this.dxHost = {
      scope: deps.scope,
      hooks: deps.hooks,
      softDeleteEnabled: this.softDeleteEnabled,
      isMissingUpdateTarget: isUpdateTargetMissingError,
      flushPendingBatchIfAny: () => this.flushPendingBatchIfAny(),
      getDriver: () => this.deps.getDriver(),
      schemaDriver: () => this.schemaDriver(),
      applyAfterReadValue: (key, value) => this.applyAfterReadValue(key, value),
      find: (query) => this.find(query),
      findCursor: (query) => this.findCursor(query),
      count: (query) => this.count(query),
      update: (key, patch, options) => this.update(key, patch, options),
      deleteMany: (keys) => this.deleteMany(keys),
      hardDelete: (key) => this.hardDelete(key),
      recordMetric: (kind, startMs, success, key, op) => this.recordMetric(kind, startMs, success, key, op),
    };
  }

  private get namespace(): string { return this.deps.scope.namespace; }
  private get inTransaction(): boolean { return Boolean(this.deps.isInTransaction?.()); }

  /** Optional point-read cache instance associated with this table. */
  get cache(): Cache | undefined { return this.deps.cache; }
  /** Whether this table exclusively owns its cache instance. */
  get ownsCache(): boolean { return Boolean(this.deps.ownsCache); }
  /** Count of write operations waiting in the auto-batch buffer. */
  get pendingBatchCount(): number { return this.writeBatcher?.pendingCount ?? 0; }
  /** The physical schema associated with this table, if any. */
  get schema(): TableSchema | MultiKeySchema | undefined { return this.currentSchema; }
  /** Whether logical soft delete is enabled for this table. */
  get softDeleteEnabled(): boolean { return Boolean(this.deps.softDelete); }
  /** Whether this table is an internal coordination table. */
  get isInternal(): boolean { return Boolean(this.deps.internal); }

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

  private dispatchWatch(key: string, value: Value | undefined, type: "set" | "delete"): void {
    const ps = this.deps.getPubSub?.(false);
    if (!ps) return;
    const evt: TableWatchEvent<Value> = { key, value, type, timestamp: Date.now() };
    ps.publish(`_watch:${this.namespace}:${key}`, evt).catch(() => {});
    ps.publish(`_watch:${this.namespace}:*`, evt).catch(() => {});
  }

  private notifyWatch(key: string, value: Value | undefined, type: "set" | "delete"): void {
    if (this.namespace.startsWith("_kvdb_") || this.namespace.startsWith("__kvdb_")) return;
    if (this.inTransaction && this.deps.registerTxCacheInvalidation) {
      this.deps.registerTxCacheInvalidation(async () => {
        this.dispatchWatch(key, value, type);
      });
      return;
    }
    this.dispatchWatch(key, value, type);
  }

  private async emitWriteEffects(items: ReadonlyArray<WriteEffectItem<Value>>): Promise<void> {
    await this.cacheCoord.syncCacheBatch(items);
    if (this.inTransaction && this.deps.registerTxCacheInvalidation) {
      const snapshot = items.slice();
      this.deps.registerTxCacheInvalidation(async () => {
        if (this.deps.hooks.has("afterWrite")) {
          for (const item of snapshot) {
            await this.deps.hooks.run("afterWrite", {
              namespace: this.namespace,
              key: item.strKey,
              value: item.value as JsonValue,
              ttlMs: item.ttlMs,
            });
          }
        }
        if (!this.namespace.startsWith("_kvdb_") && !this.namespace.startsWith("__kvdb_")) {
          for (const item of snapshot) this.dispatchWatch(item.strKey, item.value, "set");
        }
      });
      await this.cacheCoord.invalidateQueryCache();
      return;
    }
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
    await this.cacheCoord.invalidateQueryCache();
    for (const item of items) this.notifyWatch(item.strKey, item.value, "set");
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

  private async applyAfterReadRows<T extends { key: string | number; value: Value }>(rows: T[]): Promise<T[]> {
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

  private async awaitAllActiveUpdates(): Promise<void> {
    await Promise.allSettled(Array.from(this.activeUpdates.values()));
  }

  private runWithActiveUpdateLock<T>(strKey: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.activeUpdates.get(strKey);
    let next: Promise<T>;
    if (prev) {
      next = prev.catch(() => {}).then(fn);
    } else {
      try {
        next = fn();
      } catch (err) {
        next = Promise.reject(err);
      }
    }
    this.activeUpdates.set(strKey, next);
    const cleanup = () => {
      if (this.activeUpdates.get(strKey) === next) this.activeUpdates.delete(strKey);
    };
    void next.then(cleanup, cleanup);
    return next;
  }

  private async runWithActiveUpdateLocks<T>(strKeys: readonly string[], fn: () => Promise<T>): Promise<T> {
    if (strKeys.length === 0) return fn();
    if (strKeys.length === 1) return this.runWithActiveUpdateLock(strKeys[0]!, fn);
    const sorted = Array.from(new Set(strKeys)).sort();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const priors: Promise<unknown>[] = [];
    for (const k of sorted) {
      const prev = this.activeUpdates.get(k);
      if (prev) priors.push(prev.catch(() => {}));
      const chained = prev ? prev.catch(() => {}).then(() => gate) : gate;
      this.activeUpdates.set(k, chained);
      const cleanup = () => {
        if (this.activeUpdates.get(k) === chained) this.activeUpdates.delete(k);
      };
      void chained.then(cleanup, cleanup);
    }
    try {
      if (priors.length > 0) await Promise.all(priors);
      return await fn();
    } finally {
      release();
    }
  }

  private async flushPendingBatchIfAny(): Promise<void> {
    if (this.inTransaction) return;
    if (this.writeBatcher && (this.writeBatcher.pendingCount > 0 || this.writeBatcher.isFlushingNow)) {
      await this.writeBatcher.flush();
    }
  }

  private async schemaDriver(): Promise<SchemaTableDriver | undefined> {
    if (this.schemaDriverPromise) return this.schemaDriverPromise;
    this.schemaDriverPromise = (async () => {
      if (!this.currentSchema && !this.deps.schemaName) return undefined;
      const driver = await this.deps.getDriver();
      if (!driver.openSchemaTable) {
        if (this.currentSchema) {
          throw new KvdbError("UNSUPPORTED", "Driver does not support physical schema tables");
        }
        return undefined;
      }
      if (this.currentSchema) {
        return await driver.openSchemaTable(this.deps.schemaName ?? this.namespace, this.currentSchema);
      }
      try {
        return await driver.openSchemaTable(this.deps.schemaName ?? this.namespace, undefined);
      } catch (err) {
        if (err instanceof KvdbSchemaError) {
          return undefined;
        }
        // Only treat missing/unregistered schema as a plain KV table; propagate transient connection/auth errors.
        const msg = err instanceof Error ? err.message.toLowerCase() : "";
        if (msg.includes("does not exist") || msg.includes("not found") || msg.includes("not registered")) {
          return undefined;
        }
        throw err;
      }
    })().catch((err) => {
      this.schemaDriverPromise = undefined;
      throw err;
    });
    return this.schemaDriverPromise;
  }

  private recordMetric(
    kind: "read" | "write" | "delete",
    startMs: number,
    success: boolean,
    key?: string,
    op?: string,
  ): void {
    if (!this.deps.metrics) return;
    const elapsed = performance.now() - startMs;
    if (kind === "read") this.deps.metrics.recordRead(elapsed, success, key, this.namespace, op);
    else if (kind === "write") this.deps.metrics.recordWrite(elapsed, success, key, this.namespace, op);
    else this.deps.metrics.recordDelete(elapsed, success, key, this.namespace, op);
  }

  // --- Write / Lifecycle operations (delegated to table-write.ts) ---

  async set(key: string | number, value: Value, options: SetOptions<Columns> = {}): Promise<void> {
    return runSet(this.writeHost, key, value, options);
  }

  async update(
    key: string | number,
    patch: UpdatePatch<Value>,
    options: UpdateOptions<Columns, Value> = {},
  ): Promise<Value> {
    return runUpdate(this.writeHost, key, patch, options);
  }

  /** Atomically read-modify-write a schema table record (value and secondary keys). */
  async updateRecord(
    key: string | number,
    mutate: (
      current: { value: Value; keys: Columns; expiresAt?: number } | undefined,
    ) => {
      value?: Value;
      keys?: Partial<Columns>;
      ttlMs?: number;
      autoSyncKeys?: boolean;
    },
  ): Promise<{ value: Value; keys: Columns }> {
    return runUpdateRecord(this.writeHost, key, mutate);
  }

  async delete(key: string | number, options?: { hard?: boolean }): Promise<boolean> {
    return runDelete(this.writeHost, key, options);
  }

  /** Restore a logically soft-deleted record. */
  async restore(key: string | number): Promise<boolean> {
    return runRestore(this.writeHost, key);
  }

  /** Physically delete a record from the storage driver, bypassing soft delete. */
  async hardDelete(key: string | number): Promise<boolean> {
    return this.delete(key, { hard: true });
  }

  /** Clear this namespace only (not the whole backend). */
  async clear(): Promise<void> {
    return runClear(this.writeHost);
  }

  async setMany(
    items: {
      key: string | number;
      value: Value;
      ttlMs?: number;
      keys?: Record<string, unknown>;
      autoSyncKeys?: boolean;
    }[],
  ): Promise<void> {
    return runSetMany(this.writeHost, items);
  }

  async deleteMany(keys: (string | number)[]): Promise<number> {
    return runDeleteMany(this.writeHost, keys);
  }

  async deleteByPrefix(prefix: string): Promise<number> {
    return runDeleteByPrefix(this.writeHost, prefix);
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
    return runGetOrSet(this.writeHost, key, factory, options);
  }

  /** Atomically set a key only if it does not exist (or is expired/soft-deleted). */
  async setIfAbsent(key: string | number, value: Value, options: SetOptions<Columns> = {}): Promise<boolean> {
    return (await runTrySetIfAbsent(this.writeHost, key, value, options)).inserted;
  }

  /**
   * Insert a new record without requiring a separate key argument when using Schema Tables or UUID IDs.
   * Extracts `value[primaryKey]` if present, or generates a UUID for string primary keys.
   * Throws `KvdbConflictError` if the target key already exists.
   */
  async insert(
    value: Value,
    options: InsertOptions<Columns> = {},
  ): Promise<{ key: string | number; value: Value; keys: Partial<Columns> }> {
    return runInsert(this.writeHost, value, options);
  }

  /** Shallow-merge a partial object into an existing record (respecting prototype-pollution guards). */
  async patch(
    key: string | number,
    partial: Partial<Value>,
    options: UpdateOptions<Columns, Value> = {},
  ): Promise<Value> {
    return this.update(key, partial as UpdatePatch<Value>, options);
  }

  // --- Read / Query operations (delegated to table-read.ts) ---

  async get(
    key: string | number,
    options: { includeDeleted?: boolean; skipCache?: boolean } = {},
  ): Promise<Value | undefined> {
    return runGet(this.readHost, key, options);
  }

  /** Read a key, throwing `KvdbNotFoundError` (or custom error) when missing or expired. */
  async getOrThrow(key: string | number, errorOrMessage?: string | (() => Error)): Promise<Value> {
    const value = await this.get(key);
    if (value === undefined) {
      if (typeof errorOrMessage === "function") throw errorOrMessage();
      throw new KvdbNotFoundError(
        errorOrMessage ?? `Key "${String(key)}" not found in table "${this.namespace}"`,
      );
    }
    return value;
  }

  /** Check whether a record exists and is in soft-deleted state. */
  async isDeleted(key: string | number): Promise<boolean> {
    return isSoftDeletedValue(await this.get(key, { includeDeleted: true }));
  }

  async exists(key: string | number): Promise<boolean> {
    return runExists(this.readHost, key);
  }

  async getMany(
    keys: (string | number)[],
    options: { skipCache?: boolean; includeDeleted?: boolean } = {},
  ): Promise<(Value | undefined)[]> {
    return runGetMany(this.readHost, keys, options);
  }

  async getByPrefix(prefix: string): Promise<{ key: string; value: Value }[]> {
    return runGetByPrefix(this.readHost, prefix);
  }

  /** Return query execution diagnostics without scanning stored rows. */
  async explain(query: FindQuery = {}): Promise<QueryExplainResult> {
    return runExplain(this.readHost, query);
  }

  async find(query: FindQuery = {}): Promise<{ key: string; value: Value }[]> {
    return runFind(this.readHost, query);
  }

  /** Stream matching entries using an async generator (constant O(1) heap memory). */
  async *findCursor(query: FindQuery = {}): AsyncGenerator<{ key: string; value: Value }, void, unknown> {
    yield* runFindCursor(this.readHost, query);
  }

  /** Return the first matching entry or `undefined`. */
  async findOne(query: FindQuery = {}): Promise<{ key: string; value: Value } | undefined> {
    return (await this.find({ ...query, limit: 1 }))[0];
  }

  /** Count records matching a query filter with native database-level aggregation. */
  async count(query: FindQuery = {}): Promise<number> {
    return runCount(this.readHost, query);
  }

  /** Native GROUP BY count aggregation for a physical schema column (single query). */
  async countByColumn(columnName: string): Promise<Record<string, number> | undefined> {
    return runCountByColumn(this.readHost, columnName);
  }

  async findRecords(query: FindQuery = {}): Promise<PhysicalRecord<Columns, Value>[]> {
    return runFindRecords(this.readHost, query);
  }

  /** Return the first matching physical schema record or `undefined`. */
  async findOneRecord(query: FindQuery = {}): Promise<PhysicalRecord<Columns, Value> | undefined> {
    return (await this.findRecords({ ...query, limit: 1 }))[0];
  }

  /** Stream matching physical records using an async generator (constant O(1) heap memory). */
  async *findRecordsCursor(
    query: FindQuery = {},
  ): AsyncGenerator<PhysicalRecord<Columns, Value>, void, unknown> {
    yield* runFindRecordsCursor(this.readHost, query);
  }

  async getRecord(key: string | number): Promise<PhysicalRecord<Columns, Value> | undefined> {
    return runGetRecord(this.readHost, key);
  }

  /** Fast O(1) point lookup by any indexed secondary key. */
  async getBy(keyName: string, keyValue: unknown): Promise<PhysicalRecord<Columns, Value> | undefined> {
    return runGetBy(this.readHost, keyName, keyValue);
  }

  // --- High-level DX operations (delegated to table-dx.ts) ---

  /** Update multiple keys with bounded concurrency, preserving input order and per-key locking. */
  async updateMany(
    updates: Array<{ key: string | number; patch: UpdatePatch<Value>; options?: UpdateOptions<Columns, Value> }>,
    options: { concurrency?: number } = {},
  ): Promise<Value[]> {
    return runUpdateMany(this.dxHost, updates, options);
  }

  /** Stream records matching `where` in batches and update each atomically. */
  async updateWhere(
    where: Record<string, unknown>,
    mutator: (current: Value, key: string) => Value,
    options: {
      limit?: number; batchSize?: number; keys?: Record<string, unknown>;
      includeDeleted?: boolean;
    } = {},
  ): Promise<number> {
    return runUpdateWhere(this.dxHost, where, mutator, options);
  }

  /** Stream keys matching `where` and delete them in chunks. Supports `hard: true` with softDelete. */
  async deleteWhere(
    where: Record<string, unknown>,
    options: {
      limit?: number; batchSize?: number; keys?: Record<string, unknown>;
      hard?: boolean;
    } = {},
  ): Promise<number> {
    return runDeleteWhere(this.dxHost, where, options);
  }

  /** Execute a standard page-based query returning items together with total counts and page flags. */
  async paginate(query: PaginateQuery = {}): Promise<PaginatedResult<Value>> {
    return runPaginate(this.dxHost, query);
  }

  /** Unified streaming prefix scan across both basic KV tables and physical Schema tables. */
  async *scan(
    prefix?: string,
    options: { includeDeleted?: boolean } = {},
  ): AsyncGenerator<{ key: string; value: Value }, void, unknown> {
    yield* runScan(this.dxHost, prefix, options);
  }

  /** Stream all active keys (optionally filtered by prefix) across KV and Schema tables. */
  async *keys(
    prefix?: string,
    options: { includeDeleted?: boolean } = {},
  ): AsyncGenerator<string, void, unknown> {
    yield* runKeys(this.dxHost, prefix, options);
  }

  /** Atomically increment a numeric value or nested JSON property (default starts at 0). */
  async increment(
    key: string | number,
    amount: number = 1,
    options: { path?: string; ttlMs?: number; default?: number } = {},
  ): Promise<number> {
    return runIncrement(this.dxHost, key, amount, options);
  }

  /** Atomically decrement a numeric value or nested JSON property. */
  async decrement(
    key: string | number,
    amount: number = 1,
    options: { path?: string; ttlMs?: number; default?: number } = {},
  ): Promise<number> {
    return this.increment(key, -amount, options);
  }

  // --- Schema Evolution, Adapters, Watch & Blob facades ---

  async ensureIndex(jsonPath: string): Promise<void> {
    await (await this.deps.getDriver()).ensureIndex(jsonPath);
  }

  /** Dynamically add a secondary key to this table and evolve underlying physical schema. */
  async addKey(name: string, definition: KeyDefinition): Promise<void> {
    await this.awaitAllActiveUpdates();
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
    this.currentSchema = normalizeTableSchema(schemaDriver.schema);
    await this.cacheCoord.invalidateQueryCache();
  }

  /** Dynamically add an index to this table. */
  async addIndex(definition: TableIndexDefinition | MultiKeyIndexDefinition): Promise<void> {
    await this.awaitAllActiveUpdates();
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
    this.currentSchema = normalizeTableSchema(schemaDriver.schema);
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
    const channel = key === "*" ? `_watch:${this.namespace}:*` : `_watch:${this.namespace}:${key}`;
    return ps.subscribe<TableWatchEvent<Value>>(channel, handler);
  }

  /** Write an arbitrarily large binary or string object chunked across standard KV records. */
  async putBlob(key: string, data: Buffer | Uint8Array | string, options?: BlobOptions): Promise<BlobMeta> {
    return BlobStorage.putBlob(this, key, data, options);
  }

  /** Stream an arbitrarily large payload into chunked storage without buffering in RAM. */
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

function cloneTableSchema(schema: TableSchema | MultiKeySchema): TableSchema | MultiKeySchema {
  return {
    ...schema,
    ...(schema.primaryKey ? { primaryKey: { ...schema.primaryKey } } : {}),
    keys: Object.fromEntries(
      Object.entries(schema.keys).map(([k, def]) => [
        k,
        typeof def.index === "object" && def.index !== null
          ? { ...def, index: { ...def.index } }
          : { ...def },
      ]),
    ),
    ...(schema.indexes
      ? { indexes: schema.indexes.map((idx) => ({ ...idx, keys: [...idx.keys] })) }
      : {}),
  };
}
