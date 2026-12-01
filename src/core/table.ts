// Table / Namespace — the CRUD + Query facade users operate on (docs/SPEC.md §3-6).
//
// A Table owns no connection; it asks its parent KVDB for the (lazily connected)
// Driver on each call. It is the single place that:
//   - turns user keys into physical keys (core/key.ts),
//   - (de)serializes values (core/serializer.ts),
//   - parses user query documents into the AST (query/parser.ts),
//   - applies the optional point-read cache.
// Drivers see only physical keys and canonical JSON — never user-facing shapes.

import { performance } from "node:perf_hooks";
import type { Driver, UpdateResult } from "../drivers/types.js";
import type { Cache } from "../cache/cache.js";
import type { RawEntry } from "../cache/types.js";
import type { JsonValue } from "../types/json.js";
import { serializeFast, deserialize, stableStringify } from "./serializer.js";
import { KvdbError, KvdbQueryError } from "./errors.js";
import { toPhysicalKey, toUserKey, toPhysicalPrefix, namespacePrefix } from "./key.js";
import type { KeyScope } from "./key.js";
import { parseWhere, parseSchemaWhere, parseFindOptions, parsePath } from "../query/parser.js";
import type { QueryNode } from "../query/ast.js";
import { parseSelectPaths, projectValue } from "../query/projection.js";
import { compileWhere } from "../query/compiler.js";
import { compileMongoFilter } from "../drivers/mongodb/compiler.js";
import { SqliteDialect } from "../drivers/sqlite/dialect.js";
import { PostgresDialect } from "../drivers/postgres/dialect.js";
import { MysqlDialect } from "../drivers/mysql/dialect.js";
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
import { validateColumnValues } from "./table-schema.js";
import type { SchemaTableDriver } from "../drivers/types.js";
import { WriteBatcher, DEFAULT_AUTOBATCH_OPTIONS } from "./batcher.js";
import type { AutoBatchOptions, BatchFlushPayload, BatchFlushResult, BatchSetItem } from "./batcher.js";
import { isSoftDeletedValue, markSoftDeleted, unwrapSoftDeleted } from "./soft-delete.js";
import { createKeyvAdapter } from "../adapters/keyv.js";
import type { KeyvStoreAdapter } from "../adapters/keyv.js";
import { BlobStorage } from "../blob/blob.js";
import type { BlobMeta, BlobOptions } from "../blob/types.js";
import type { PubSubManager } from "../pubsub/pubsub.js";
import type { Subscription, TableWatchEvent } from "../pubsub/types.js";
import type { MetricsCollector } from "../metrics/metrics.js";


/** User-facing query document for `find` (parsed into the AST internally). */
export interface FindQuery {
  where?: Record<string, unknown>;
  /** Schema tables may explicitly target physical columns or value JSON. */
  columns?: Record<string, unknown>;
  limit?: number;
  offset?: number;
  sort?: { path: string; direction?: "asc" | "desc" }[];
  /** Include logically soft-deleted records. Default: false. */
  includeDeleted?: boolean;
  /** Project only specific dotted fields from returned value objects. */
  select?: string[];
  /** Yield to the Node.js event loop every N streamed rows in synchronous drivers. */
  yieldEvery?: number;
}

export interface QueryExplainResult {
  provider: string;
  namespace: string;
  tableType: "kv" | "schema";
  queryCacheEnabled: boolean;
  queryCacheHitPossible: boolean;
  pendingBatchCount: number;
  willFlushBatch: boolean;
  hasCustomSort: boolean;
  usedPhysicalColumns: string[];
  pushedDownSelect?: string[];
  willUseKeysetCursor: boolean;
  whereAst: QueryNode;
  compiled?: {
    sql?: string;
    paramsCount?: number;
    mongoFilter?: Record<string, unknown>;
  };
}

export interface SetOptions<Columns = Record<string, unknown>> {
  ttlMs?: number;
  columns?: Partial<Columns> | Record<string, unknown>;
  keys?: Partial<Columns> | Record<string, unknown>;
  /** Skip populating point cache for large/ephemeral entries (e.g. blob chunks). */
  skipCache?: boolean;
}

export interface UpdateOptions<Columns = Record<string, unknown>, Value = unknown>
  extends SetOptions<Columns> {
  /**
   * If true, inserts a new record with default/patch if the key does not exist.
   */
  upsert?: boolean;
  /**
   * Base value used when upserting a non-existent key.
   */
  default?: Value | (() => Value);
}

/**
 * The change applied by {@link Table.update}. Either a partial object that is
 * shallow-merged into the stored value, or a function that receives the current
 * value and returns the next one (for nested or computed edits).
 */
export type UpdatePatch<Value> = Partial<Value> | ((current: Value) => Value);

export interface QueryCacheOptions {
  enabled?: boolean;
  ttlMs?: number;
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

export class Table<Value = JsonValue, Columns extends Record<string, unknown> = Record<string, unknown>> {
  private readonly writeBatcher?: WriteBatcher<Value>;
  private readonly autoBatchOptions?: AutoBatchOptions;
  private readonly queryCacheEnabled: boolean;
  private readonly queryCacheTtlMs?: number;
  private readonly queryCachePrefix: string;
  private readonly queryCacheEpochKey: string;
  private readonly instanceQueryNonce = Math.random().toString(36).slice(2, 8);
  private localQueryEpoch = 0;
  private readonly activeUpdates = new Map<string, Promise<unknown>>();

  constructor(private readonly deps: TableDependencies) {
    const opts = typeof deps.autoBatch === "boolean"
      ? (deps.autoBatch ? DEFAULT_AUTOBATCH_OPTIONS : undefined)
      : deps.autoBatch;
    if (opts) {
      this.autoBatchOptions = opts;
      this.writeBatcher = new WriteBatcher<Value>(
        async (payload) => this.flushBatch(payload),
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

  /** Resolve physical driver key for this table's namespace (used by internal coordinators). */
  resolvePhysicalKey(key: string | number): string {
    return toPhysicalKey(this.deps.scope, String(key));
  }

  /** Resolve underlying storage driver (used for native capability fast-paths). */
  getDriver(): Promise<Driver> {
    return this.deps.getDriver();
  }

  private async queryCacheKey(kind: "find" | "count" | "records", query: FindQuery): Promise<string | undefined> {
    if (!this.queryCacheEnabled || !this.deps.cache || this.inTransaction) return undefined;
    const epoch = await this.getQueryCacheEpoch();
    return `${this.queryCachePrefix}v${epoch}:${kind}:${canonicalQueryString(query)}`;
  }

  private get inTransaction(): boolean {
    return Boolean(this.deps.isInTransaction?.());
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

  private async invalidateAllTableCaches(isSchema: boolean): Promise<void> {
    if (!this.deps.cache) return;
    await this.invalidateQueryCache();
    const pointPrefix = isSchema
      ? `schema:${this.deps.scope.tablePrefix}${this.deps.schemaName ?? this.namespace}:`
      : namespacePrefix(this.deps.scope);
    await this.deps.cache.deleteByPrefix(pointPrefix);
  }

  /** Immediately flushes all queued writes in the auto-batch buffer. */
  async flush(): Promise<void> {
    if (this.writeBatcher) {
      await this.writeBatcher.flush();
    }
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

  private notifyWatch(key: string, value: Value | undefined, type: "set" | "delete"): void {
    if (this.namespace.startsWith("_kvdb_") || this.namespace.startsWith("__kvdb_")) {
      return;
    }
    const ps = this.deps.getPubSub?.(false);
    if (ps) {
      const evt: TableWatchEvent<Value> = {
        key,
        value,
        type,
        timestamp: Date.now(),
      };
      ps.publish(`_watch:${this.namespace}:${key}`, evt).catch(() => {});
      ps.publish(`_watch:${this.namespace}:*`, evt).catch(() => {});
    }
  }

  private remainingBatchTtl(item: BatchSetItem<Value>): number | undefined {
    if (item.ttlMs === undefined) return undefined;
    const elapsed = Date.now() - (item.enqueuedAt ?? Date.now());
    return item.ttlMs - elapsed;
  }

  private async emitAfterWriteBatch(sets: readonly BatchSetItem<Value>[]): Promise<void> {
    if (!this.deps.hooks.has("afterWrite")) return;
    for (const item of sets) {
      await this.deps.hooks.run("afterWrite", {
        namespace: this.namespace,
        key: String(item.key),
        value: item.value as JsonValue,
        ttlMs: item.ttlMs,
      });
    }
  }

  private async flushBatch(payload: BatchFlushPayload<Value>): Promise<BatchFlushResult | void> {
    const result = await this.executeFlushBatch(payload);
    await this.invalidateQueryCache();
    return result;
  }

  private async executeFlushBatch(payload: BatchFlushPayload<Value>): Promise<BatchFlushResult | void> {
    const schema = await this.schemaDriver();
    const isSequential =
      this.autoBatchOptions?.coalesce === false && Boolean(payload.operations?.length);

    if (schema) {
      return this.flushSchemaBatch(schema, payload, isSequential);
    }
    const driver = await this.deps.getDriver();
    return this.flushKvBatch(driver, payload, isSequential);
  }

  private async flushSchemaBatch(
    schema: SchemaTableDriver,
    payload: BatchFlushPayload<Value>,
    isSequential: boolean,
  ): Promise<BatchFlushResult> {
    const deletedKeys = new Set<string | number>();

    if (isSequential) {
      for (const op of payload.operations) {
        if (op.type === "set" && op.item) {
          const effectiveTtl = this.remainingBatchTtl(op.item);
          const cKey = this.cacheKey(String(op.item.key), true);
          const columns = validateColumnValues(schema.schema, op.item.keys);
          await schema.setRecord(
            op.item.key,
            serializeFast(op.item.value as JsonValue),
            columns,
            effectiveTtl,
          );
          if (this.deps.cache) {
            await this.deps.cache.set(cKey, op.item.value, effectiveTtl);
          }
          await this.emitAfterWriteBatch([op.item]);
        } else if (op.type === "delete") {
          const ok = await schema.delete(op.key);
          if (ok) deletedKeys.add(op.key);
          if (this.deps.cache) {
            await this.deps.cache.delete(this.cacheKey(String(op.key), true));
          }
        }
      }
      return { deletedKeys };
    }

    if (payload.sets.length > 0) {
      const recordsToSet = payload.sets.map((item) => ({
        key: item.key,
        value: serializeFast(item.value as JsonValue),
        columns: validateColumnValues(schema.schema, item.keys),
        ttlMs: this.remainingBatchTtl(item),
      }));

      if (schema.setRecords && payload.sqlAggregation) {
        await schema.setRecords(recordsToSet);
      } else {
        for (const r of recordsToSet) {
          await schema.setRecord(r.key, r.value, r.columns, r.ttlMs);
        }
      }

      if (this.deps.cache) {
        for (const item of payload.sets) {
          if (this.writeBatcher?.hasPending(item.key)) continue;
          await this.deps.cache.set(
            this.cacheKey(String(item.key), true),
            item.value,
            this.remainingBatchTtl(item),
          );
        }
      }
      await this.emitAfterWriteBatch(payload.sets);
    }

    if (payload.deletes.length > 0) {
      for (const key of payload.deletes) {
        const ok = await schema.delete(key);
        if (ok) deletedKeys.add(key);
      }
      if (this.deps.cache) {
        for (const key of payload.deletes) {
          await this.deps.cache.delete(this.cacheKey(String(key), true));
        }
      }
    }

    return { deletedKeys };
  }

  private async flushKvBatch(
    driver: Driver,
    payload: BatchFlushPayload<Value>,
    isSequential: boolean,
  ): Promise<BatchFlushResult> {
    const deletedKeys = new Set<string | number>();

    if (isSequential) {
      for (const op of payload.operations) {
        const pk = toPhysicalKey(this.deps.scope, String(op.key));
        if (op.type === "set" && op.item) {
          const effectiveTtl = this.remainingBatchTtl(op.item);
          await driver.set(pk, serializeFast(op.item.value as JsonValue), effectiveTtl);
          if (this.deps.cache) {
            await this.deps.cache.set(pk, op.item.value, effectiveTtl);
          }
          await this.emitAfterWriteBatch([op.item]);
        } else if (op.type === "delete") {
          const ok = await driver.delete(pk);
          if (ok) deletedKeys.add(op.key);
          if (this.deps.cache) {
            await this.deps.cache.delete(pk);
          }
        }
      }
      return { deletedKeys };
    }

    if (payload.sets.length > 0) {
      const entries = payload.sets.map((item) => ({
        key: toPhysicalKey(this.deps.scope, String(item.key)),
        value: serializeFast(item.value as JsonValue),
        ttlMs: this.remainingBatchTtl(item),
      }));

      if (driver.setMany && payload.sqlAggregation) {
        await driver.setMany(entries);
      } else {
        for (const entry of entries) {
          await driver.set(entry.key, entry.value, entry.ttlMs);
        }
      }

      if (this.deps.cache) {
        for (const item of payload.sets) {
          if (this.writeBatcher?.hasPending(item.key)) continue;
          await this.deps.cache.set(
            toPhysicalKey(this.deps.scope, String(item.key)),
            item.value,
            this.remainingBatchTtl(item),
          );
        }
      }
      await this.emitAfterWriteBatch(payload.sets);
    }

    if (payload.deletes.length > 0) {
      const physicalKeys = payload.deletes.map((k) => toPhysicalKey(this.deps.scope, String(k)));
      if (payload.deletes.length > 1 && driver.deleteMany && driver.getMany) {
        const existing = await driver.getMany(physicalKeys);
        await driver.deleteMany(physicalKeys);
        for (let i = 0; i < existing.length; i++) {
          if (existing[i] !== undefined) deletedKeys.add(payload.deletes[i]!);
        }
      } else {
        for (let i = 0; i < physicalKeys.length; i++) {
          const ok = await driver.delete(physicalKeys[i]!);
          if (ok) deletedKeys.add(payload.deletes[i]!);
        }
      }
      if (this.deps.cache) {
        for (const pk of physicalKeys) {
          await this.deps.cache.delete(pk);
        }
      }
    }

    return { deletedKeys };
  }

  /** Optional point-read cache instance associated with this table. */
  get cache(): Cache | undefined {
    return this.deps.cache;
  }

  private get namespace(): string {
    return this.deps.scope.namespace;
  }

  private cacheKey(key: string, isSchema: boolean): string {
    return isSchema
      ? `schema:${this.deps.scope.tablePrefix}${this.deps.schemaName ?? this.namespace}:${key}`
      : toPhysicalKey(this.deps.scope, key);
  }

  private schemaDriverPromise: Promise<SchemaTableDriver | undefined> | undefined;

  private async schemaDriver(): Promise<SchemaTableDriver | undefined> {
    if (this.schemaDriverPromise) return this.schemaDriverPromise;
    this.schemaDriverPromise = (async () => {
      if (!this.deps.schema && !this.deps.schemaName) return undefined;
      const driver = await this.deps.getDriver();
      if (!driver.openSchemaTable) {
        if (this.deps.schema) throw new KvdbError("UNSUPPORTED", "Driver does not support physical schema tables");
        return undefined;
      }
      if (this.deps.schema) {
        return await driver.openSchemaTable(this.deps.schemaName ?? this.namespace, this.deps.schema);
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
    if (this.activeUpdates.has(strKey)) {
      await this.activeUpdates.get(strKey)!.catch(() => {});
    }
    const before = this.deps.hooks.has("beforeWrite")
      ? await this.deps.hooks.run("beforeWrite", {
          namespace: this.namespace,
          key: strKey,
          value: value as JsonValue,
          ttlMs: options.ttlMs,
        })
      : {
          namespace: this.namespace,
          key: strKey,
          value: value as JsonValue,
          ttlMs: options.ttlMs,
        };

    if (this.writeBatcher && !this.inTransaction) {
      const rawKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
      await this.writeBatcher.enqueue({
        key,
        value: before.value as Value,
        keys: rawKeys,
        ttlMs: before.ttlMs,
      });
      this.notifyWatch(strKey, before.value as Value, "set");
      this.deps.metrics?.recordWrite(performance.now() - start, true, strKey);
      return;
    }

    const schema = await this.schemaDriver();
    const cKey = this.cacheKey(strKey, Boolean(schema));
    if (schema) {
      const rawKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
      const columns = validateColumnValues(schema.schema, rawKeys);
      await schema.setRecord(key, serializeFast(before.value), columns, before.ttlMs);
      await this.syncCacheOnWrite(cKey, before.value as Value, before.ttlMs, options.skipCache);
      if (this.deps.hooks.has("afterWrite")) {
        await this.deps.hooks.run("afterWrite", before);
      }
      await this.invalidateQueryCache();
      this.notifyWatch(strKey, before.value as Value, "set");
      this.deps.metrics?.recordWrite(performance.now() - start, true, strKey);
      return;
    }

    const driver = await this.deps.getDriver();
    await driver.set(cKey, serializeFast(before.value), before.ttlMs);
    await this.syncCacheOnWrite(cKey, before.value as Value, before.ttlMs, options.skipCache);
    if (this.deps.hooks.has("afterWrite")) {
      await this.deps.hooks.run("afterWrite", before);
    }
    await this.invalidateQueryCache();
    this.notifyWatch(strKey, before.value as Value, "set");
    this.deps.metrics?.recordWrite(performance.now() - start, true, strKey);
  }

  /**
   * Partially update an existing value (atomic read-modify-write).
   *
   * - **Object patch** (`{ age: 21 }`): shallow-merges its top-level fields into
   *   the stored object (`{ ...current, ...patch }`). Set a field to `undefined`
   *   in the patch to drop it (canonical JSON semantics, see core/serializer.ts).
   * - **Function patch** (`(current) => next`): receives the current value and
   *   returns the next one — use this for nested or computed edits.
   *
   * The merge runs *inside the driver's transaction* with the row locked, so
   * concurrent updates to the same key serialize instead of clobbering each
   * other (drivers/types.ts `update`). Behaviour is identical on every backend.
   *
   * The existing TTL is preserved unless `options.ttlMs` overrides it. Throws
   * `KvdbError("QUERY")` if the key does not exist (use {@link set} to create).
   * Returns the value that was written. Note: because the merge happens under
   * the lock (where async hooks cannot run), `update` fires `afterWrite` but not
   * `beforeWrite` — use {@link set} when a plugin must rewrite the value.
   */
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

  async update(
    key: string | number,
    patch: UpdatePatch<Value>,
    options: UpdateOptions<Columns, Value> = {},
  ): Promise<Value> {
    assertPrimitiveKey(key);
    const strKey = String(key);

    if (this.writeBatcher && !this.inTransaction) {
      // 1. In-memory fast path: check pending batch buffer first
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
          const base = typeof options.default === "function" ? (options.default as any)() : options.default;
          const written = applyPatch(base as Value, patch);
          const writtenTtl = options.ttlMs;
          await this.set(key, written, {
            ...options,
            ttlMs: writtenTtl,
            keys: (options.keys ?? options.columns) as any,
          });
          return written;
        }
        const currentVal = pending.item?.value as Value;
        const written = applyPatch(currentVal, patch);
        const writtenTtl = options.ttlMs ?? pending.item?.ttlMs;
        await this.set(key, written, {
          ...options,
          ttlMs: writtenTtl,
          keys: (options.keys ?? options.columns ?? pending.item?.keys) as any,
        });
        return written;
      }
    }

    return this.runWithActiveUpdateLock(strKey, async () => {
      if (this.writeBatcher && !this.inTransaction) {
        // Ensure any queued/in-flight batch for this key settles before direct atomic update
        if (this.writeBatcher.hasPending(key) || this.writeBatcher.getInFlight(key)) {
          await this.writeBatcher.flush();
        }
      }
      return this.executeDirectUpdate(key, strKey, patch, options);
    });
  }

  private async executeDirectUpdate(
    key: string | number,
    strKey: string,
    patch: UpdatePatch<Value>,
    options: UpdateOptions<Columns, Value>,
  ): Promise<Value> {
    const schema = await this.schemaDriver();
    const cKey = this.cacheKey(strKey, Boolean(schema));
    if (schema) {
      let written!: Value;
      let writtenTtl: number | undefined;
      const colsToUpdate = (options.keys ?? options.columns) as Record<string, unknown> | undefined;

      if (schema.updateRecord) {
        await schema.updateRecord(key, (current) => {
          const parsedVal = current ? deserialize<Value>(current.value) : undefined;
          const effectivelyMissing =
            current === undefined || (this.softDeleteEnabled && isSoftDeletedValue(parsedVal));
          if (effectivelyMissing) {
            if (!options.upsert) {
              throw new KvdbError(
                "QUERY",
                `Cannot update key "${key}" in namespace "${this.deps.schemaName ?? this.namespace}": it does not exist`,
              );
            }
            const base = typeof options.default === "function" ? (options.default as any)() : options.default;
            written = applyPatch(base as Value, patch);
            writtenTtl = options.ttlMs;
            const validated = validateColumnValues(
              schema.schema,
              colsToUpdate ?? current?.columns,
            );
            return {
              value: serializeFast(written as JsonValue),
              ttlMs: writtenTtl,
              columns: validated,
            };
          }
          written = applyPatch(parsedVal as Value, patch);
          writtenTtl = options.ttlMs ?? ttlFromExpiry(current.expiresAt);
          const validated = colsToUpdate
            ? validateColumnValues(schema.schema, { ...current.columns, ...colsToUpdate })
            : undefined;
          return {
            value: serializeFast(written as JsonValue),
            ttlMs: writtenTtl,
            columns: validated,
          };
        });
      } else {
        const record = await schema.getRecord(key);
        const parsedVal = record ? deserialize<Value>(record.value) : undefined;
        const effectivelyMissing =
          record === undefined || (this.softDeleteEnabled && isSoftDeletedValue(parsedVal));
        if (effectivelyMissing) {
          if (!options.upsert) {
            throw new KvdbError(
              "QUERY",
              `Cannot update key "${key}" in namespace "${this.deps.schemaName ?? this.namespace}": it does not exist`,
            );
          }
          const base = typeof options.default === "function" ? (options.default as any)() : options.default;
          written = applyPatch(base as Value, patch);
          writtenTtl = options.ttlMs;
          const validated = validateColumnValues(schema.schema, colsToUpdate ?? record?.columns);
          await schema.setRecord(key, serializeFast(written as JsonValue), validated, writtenTtl);
        } else {
          written = applyPatch(parsedVal as Value, patch);
          writtenTtl = options.ttlMs ?? ttlFromExpiry(record.expiresAt);
          const mergedCols = colsToUpdate
            ? validateColumnValues(schema.schema, { ...record.columns, ...colsToUpdate })
            : record.columns;
          await schema.setRecord(key, serializeFast(written as JsonValue), mergedCols, writtenTtl);
        }
      }

      await this.syncCacheOnWrite(cKey, written, writtenTtl);
      if (this.deps.hooks.has("afterWrite")) {
        await this.deps.hooks.run("afterWrite", {
          namespace: this.namespace,
          key: strKey,
          value: written as JsonValue,
          ttlMs: writtenTtl,
        });
      }
      await this.invalidateQueryCache();
      this.notifyWatch(strKey, written, "set");
      return written;
    }

    const driver = await this.deps.getDriver();
    let written!: Value;
    let writtenTtl: number | undefined;
    // Pure read→merge→serialize, run by the driver under the row lock.
    const mutate = (current: RawEntry | undefined): UpdateResult => {
      const parsedVal = current ? deserialize<Value>(current.value) : undefined;
      const effectivelyMissing =
        current === undefined || (this.softDeleteEnabled && isSoftDeletedValue(parsedVal));
      if (effectivelyMissing) {
        if (!options.upsert) {
          throw new KvdbError(
            "QUERY",
            `Cannot update key "${strKey}" in namespace "${this.namespace}": it does not exist`,
          );
        }
        const base = typeof options.default === "function" ? (options.default as any)() : options.default;
        written = applyPatch(base as Value, patch);
        writtenTtl = options.ttlMs;
        return { value: serializeFast(written as JsonValue), ttlMs: writtenTtl };
      }
      written = applyPatch(parsedVal as Value, patch);
      writtenTtl = options.ttlMs ?? ttlFromExpiry(current.expiresAt);
      return { value: serializeFast(written), ttlMs: writtenTtl };
    };


    if (driver.update) {
      await driver.update(cKey, mutate);
    } else {
      // Non-atomic fallback for custom drivers without a native atomic update.
      const result = mutate(await driver.get(cKey));
      await driver.set(cKey, result.value, result.ttlMs);
    }

    await this.syncCacheOnWrite(cKey, written, writtenTtl);
    if (this.deps.hooks.has("afterWrite")) {
      await this.deps.hooks.run("afterWrite", {
        namespace: this.namespace,
        key: strKey,
        value: written as JsonValue,
        ttlMs: writtenTtl,
      });
    }
    await this.invalidateQueryCache();
    this.notifyWatch(strKey, written, "set");
    return written;
  }

  /**
   * Atomically read-modify-write a schema table record (both value and secondary keys/columns)
   * under row-level lock or transaction.
   *
   * Mutator receives { value, columns, expiresAt } and returns updated value and/or columns.
   * If mutator throws, transaction aborts and row remains untouched.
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
    if (this.writeBatcher) {
      await this.writeBatcher.flush();
    }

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

    if (schema.updateRecord) {
      await schema.updateRecord(key, (current) => {
        let parsedCurrent: { value: Value; columns: Columns; expiresAt?: number } | undefined;
        if (current) {
          parsedCurrent = {
            value: deserialize<Value>(current.value),
            columns: current.columns as Columns,
            expiresAt: current.expiresAt,
          };
        }
        const mutation = mutate(parsedCurrent);
        finalValue = mutation.value !== undefined ? mutation.value : parsedCurrent ? parsedCurrent.value : (undefined as any);
        const mergedCols = {
          ...(parsedCurrent ? parsedCurrent.columns : {}),
          ...(mutation.columns ?? {}),
        } as Record<string, unknown>;
        const validatedCols = validateColumnValues(schema.schema, mergedCols);
        finalColumns = validatedCols as Columns;
        const ttl = mutation.ttlMs ?? (parsedCurrent?.expiresAt ? ttlFromExpiry(parsedCurrent.expiresAt) : undefined);
        finalTtl = ttl;

        return {
          value: serializeFast(finalValue as JsonValue),
          columns: validatedCols,
          ttlMs: ttl,
        };
      });
    } else {
      const record = await schema.getRecord(key);
      let parsedCurrent: { value: Value; columns: Columns; expiresAt?: number } | undefined;
      if (record) {
        parsedCurrent = {
          value: deserialize<Value>(record.value),
          columns: record.columns as Columns,
          expiresAt: record.expiresAt,
        };
      }
      const mutation = mutate(parsedCurrent);
      finalValue = mutation.value !== undefined ? mutation.value : parsedCurrent ? parsedCurrent.value : (undefined as any);
      const mergedCols = {
        ...(parsedCurrent ? parsedCurrent.columns : {}),
        ...(mutation.columns ?? {}),
      } as Record<string, unknown>;
      const validatedCols = validateColumnValues(schema.schema, mergedCols);
      finalColumns = validatedCols as Columns;
      const ttl = mutation.ttlMs ?? (parsedCurrent?.expiresAt ? ttlFromExpiry(parsedCurrent.expiresAt) : undefined);
      finalTtl = ttl;

      await schema.setRecord(key, serializeFast(finalValue as JsonValue), validatedCols, ttl);
    }

    await this.syncCacheOnWrite(cKey, finalValue, finalTtl);
    if (this.deps.hooks.has("afterWrite")) {
      await this.deps.hooks.run("afterWrite", {
        namespace: this.namespace,
        key: strKey,
        value: finalValue as JsonValue,
      });
    }
    await this.invalidateQueryCache();
    this.notifyWatch(strKey, finalValue, "set");
    return { value: finalValue, columns: finalColumns };
  }

  private readBatchOverlay(key: string | number): { handled: boolean; value?: Value } {
    if (!this.writeBatcher || this.inTransaction) return { handled: false };
    const entry = this.writeBatcher.getPending(key) ?? this.writeBatcher.getInFlight(key);
    if (!entry) return { handled: false };
    if (entry.type === "set" && entry.item) {
      const isExpired =
        entry.item.ttlMs !== undefined &&
        Date.now() - (entry.item.enqueuedAt ?? 0) >= entry.item.ttlMs;
      if (!isExpired) {
        return { handled: true, value: safeClone(entry.item.value as Value) };
      }
    }
    return { handled: true, value: undefined };
  }

  async get(
    key: string | number,
    options: { includeDeleted?: boolean } = {},
  ): Promise<Value | undefined> {
    assertPrimitiveKey(key);
    const start = performance.now();
    const strKey = String(key);
    if (this.activeUpdates.has(strKey)) {
      await this.activeUpdates.get(strKey)!.catch(() => {});
    }
    if (this.deps.hooks.has("beforeRead")) {
      await this.deps.hooks.run("beforeRead", { namespace: this.namespace, key: strKey, value: undefined });
    }

    const overlay = this.readBatchOverlay(key);
    let value = overlay.value;

    if (!overlay.handled) {
      const schema = await this.schemaDriver();
      const cKey = this.cacheKey(strKey, Boolean(schema));
      const cached =
        this.deps.cache && !this.inTransaction
          ? await this.deps.cache.get<Value>(cKey)
          : undefined;
      if (cached !== undefined) {
        this.deps.metrics?.recordCache(true);
        value = cached;
      } else {
        this.deps.metrics?.recordCache(false);
        if (schema) {
          const record = await schema.getRecord(key);
          if (record !== undefined) {
            value = deserialize<Value>(record.value);
            if (this.deps.cache && !this.inTransaction) {
              const remainingTtl = ttlFromExpiry(record.expiresAt);
              await this.deps.cache.set(cKey, value, remainingTtl);
            }
          }
        } else {
          const driver = await this.deps.getDriver();
          const entry = await driver.get(cKey);
          if (entry !== undefined) {
            value = deserialize<Value>(entry.value);
            if (this.deps.cache && !this.inTransaction) {
              const remainingTtl = ttlFromExpiry(entry.expiresAt);
              await this.deps.cache.set(cKey, value, remainingTtl);
            }
          }
        }
      }
    }

    if (this.softDeleteEnabled && !options.includeDeleted && isSoftDeletedValue(value)) {
      value = undefined;
    }

    let finalValue = value;
    if (this.deps.hooks.has("afterRead")) {
      const after = await this.deps.hooks.run("afterRead", {
        namespace: this.namespace,
        key: strKey,
        value: value as JsonValue | undefined,
      });
      finalValue = after.value as Value | undefined;
    }
    this.deps.metrics?.recordRead(performance.now() - start, finalValue !== undefined, strKey);
    return finalValue;
  }


  async delete(key: string | number, options?: { hard?: boolean }): Promise<boolean> {
    assertPrimitiveKey(key);
    const start = performance.now();
    const strKey = String(key);
    if (this.activeUpdates.has(strKey)) {
      await this.activeUpdates.get(strKey)!.catch(() => {});
    }

    if (this.softDeleteEnabled && !options?.hard) {
      await this.flushPendingBatchIfAny();
      const schema = await this.schemaDriver();
      const cKey = this.cacheKey(strKey, Boolean(schema));
      let updated = false;
      const deletedAt = Date.now();

      if (schema) {
        const rec = await schema.getRecord(key);
        if (rec) {
          const val = deserialize<Value>(rec.value);
          if (!isSoftDeletedValue(val)) {
            const softDeleted = markSoftDeleted(val, deletedAt);
            const remainingTtl = ttlFromExpiry(rec.expiresAt);
            await schema.setRecord(key, serializeFast(softDeleted as JsonValue), rec.columns, remainingTtl);
            await this.syncCacheOnWrite(cKey, softDeleted as Value, remainingTtl);
            updated = true;
          }
        }
      } else {
        const driver = await this.deps.getDriver();
        const entry = await driver.get(cKey);
        if (entry) {
          const val = deserialize<Value>(entry.value);
          if (!isSoftDeletedValue(val)) {
            const softDeleted = markSoftDeleted(val, deletedAt);
            const remainingTtl = ttlFromExpiry(entry.expiresAt);
            await driver.set(cKey, serializeFast(softDeleted as JsonValue), remainingTtl);
            await this.syncCacheOnWrite(cKey, softDeleted as Value, remainingTtl);
            updated = true;
          }
        }
      }

      if (updated) {
        await this.invalidateQueryCache();
        this.notifyWatch(strKey, undefined, "delete");
      }
      this.deps.metrics?.recordDelete(performance.now() - start, updated, strKey);
      return updated;
    }

    if (this.writeBatcher && !this.inTransaction) {
      const ok = await this.writeBatcher.enqueueDelete(key);
      this.notifyWatch(strKey, undefined, "delete");
      this.deps.metrics?.recordDelete(performance.now() - start, ok, strKey);
      return ok;
    }
    const schema = await this.schemaDriver();
    const cKey = this.cacheKey(strKey, Boolean(schema));
    await this.syncCacheOnWrite(cKey, undefined);
    let ok = false;
    if (schema) {
      ok = await schema.delete(key);
    } else {
      const driver = await this.deps.getDriver();
      ok = await driver.delete(cKey);
    }
    if (ok) {
      await this.invalidateQueryCache();
      this.notifyWatch(strKey, undefined, "delete");
    }
    this.deps.metrics?.recordDelete(performance.now() - start, ok, strKey);
    return ok;
  }

  /**
   * Restore a logically soft-deleted record.
   */
  async restore(key: string | number): Promise<boolean> {
    assertPrimitiveKey(key);
    await this.flushPendingBatchIfAny();
    const schema = await this.schemaDriver();
    const strKey = String(key);
    const cKey = this.cacheKey(strKey, Boolean(schema));

    if (schema) {
      const rec = await schema.getRecord(key);
      if (!rec) return false;
      const val = deserialize<Value>(rec.value);
      if (!isSoftDeletedValue(val)) return false;
      const restored = unwrapSoftDeleted<Value>(val);
      const remainingTtl = ttlFromExpiry(rec.expiresAt);
      await schema.setRecord(key, serializeFast(restored as JsonValue), rec.columns, remainingTtl);
      await this.syncCacheOnWrite(cKey, restored, remainingTtl);
      await this.invalidateQueryCache();
      this.notifyWatch(strKey, restored, "set");
      return true;
    }

    const driver = await this.deps.getDriver();
    const entry = await driver.get(cKey);
    if (!entry) return false;
    const val = deserialize<Value>(entry.value);
    if (!isSoftDeletedValue(val)) return false;
    const restored = unwrapSoftDeleted<Value>(val);
    const remainingTtl = ttlFromExpiry(entry.expiresAt);
    await driver.set(cKey, serializeFast(restored as JsonValue), remainingTtl);
    await this.syncCacheOnWrite(cKey, restored, remainingTtl);
    await this.invalidateQueryCache();
    this.notifyWatch(strKey, restored, "set");
    return true;
  }

  /**
   * Physically delete a record from the storage driver, bypassing soft delete.
   */
  async hardDelete(key: string | number): Promise<boolean> {
    return this.delete(key, { hard: true });
  }

  /**
   * Check whether a record exists and is in soft-deleted state.
   */
  async isDeleted(key: string | number): Promise<boolean> {
    const existing = await this.get(key, { includeDeleted: true });
    return isSoftDeletedValue(existing);
  }

  async exists(key: string | number): Promise<boolean> {
    assertPrimitiveKey(key);
    if (this.softDeleteEnabled) {
      return (await this.get(key)) !== undefined;
    }
    const overlay = this.readBatchOverlay(key);
    if (overlay.handled) {
      return overlay.value !== undefined;
    }
    const schema = await this.schemaDriver();
    if (schema) return (await schema.getRecord(key)) !== undefined;
    const driver = await this.deps.getDriver();
    return driver.has(toPhysicalKey(this.deps.scope, String(key)));
  }

  /** Clear this namespace only (not the whole backend). */
  async clear(): Promise<void> {
    if (this.writeBatcher) {
      await this.writeBatcher.flush();
    }
    const schema = await this.schemaDriver();
    if (schema) {
      await schema.clear();
      await this.invalidateAllTableCaches(true);
      return;
    }
    const driver = await this.deps.getDriver();
    await driver.deleteByPrefix(namespacePrefix(this.deps.scope));
    await this.invalidateAllTableCaches(false);
  }

  async getMany(
    keys: (string | number)[],
    options: { skipCache?: boolean } = {},
  ): Promise<(Value | undefined)[]> {
    for (const k of keys) assertPrimitiveKey(k);
    if (keys.length === 0) return [];
    if (this.softDeleteEnabled) {
      return Promise.all(keys.map((k) => this.get(k)));
    }
    if (this.writeBatcher && (this.writeBatcher.pendingCount > 0 || this.writeBatcher.isFlushingNow)) {
      await this.writeBatcher.flush();
    }
    const schema = await this.schemaDriver();
    if (schema) {
      return Promise.all(keys.map((k) => this.get(k)));
    }
    const start = performance.now();
    const driver = await this.deps.getDriver();
    const strKeys = keys.map(String);
    const physicalKeys = strKeys.map((key) => toPhysicalKey(this.deps.scope, key));

    const results: (Value | undefined)[] = new Array(keys.length);
    const missIndices: number[] = [];
    const missPhysicalKeys: string[] = [];

    if (this.deps.cache && !options.skipCache && !this.inTransaction) {
      const cachedValues = await Promise.all(
        physicalKeys.map((pk) => this.deps.cache!.get<Value>(pk)),
      );
      for (let i = 0; i < cachedValues.length; i++) {
        if (cachedValues[i] !== undefined) {
          results[i] = cachedValues[i];
          this.deps.metrics?.recordCache(true);
        } else {
          this.deps.metrics?.recordCache(false);
          missIndices.push(i);
          missPhysicalKeys.push(physicalKeys[i]!);
        }
      }
    } else {
      for (let i = 0; i < physicalKeys.length; i++) {
        missIndices.push(i);
        missPhysicalKeys.push(physicalKeys[i]!);
      }
    }

    if (missPhysicalKeys.length > 0) {
      const entries = driver.getMany
        ? await driver.getMany(missPhysicalKeys)
        : await Promise.all(missPhysicalKeys.map((key) => driver.get(key)));
      const backfills: Promise<void>[] = [];
      for (let m = 0; m < entries.length; m++) {
        const entry = entries[m];
        const origIdx = missIndices[m]!;
        if (entry !== undefined) {
          const val = deserialize<Value>(entry.value);
          results[origIdx] = val;
          if (this.deps.cache && !options.skipCache && !this.inTransaction) {
            backfills.push(
              this.deps.cache.set(missPhysicalKeys[m]!, val, ttlFromExpiry(entry.expiresAt)),
            );
          }
        }
      }
      if (backfills.length > 0) await Promise.all(backfills);
    }

    this.deps.metrics?.recordRead(performance.now() - start, results.some((v) => v !== undefined));
    return results;
  }

  async setMany(
    items: {
      key: string | number;
      value: Value;
      ttlMs?: number;
      keys?: Record<string, unknown>;
      columns?: Record<string, unknown>;
    }[],
  ): Promise<void> {
    for (const item of items) assertPrimitiveKey(item.key);
    if (items.length === 0) return;
    const start = performance.now();
    if (this.writeBatcher && (this.writeBatcher.pendingCount > 0 || this.writeBatcher.isFlushingNow)) {
      await this.writeBatcher.flush();
    }
    const schema = await this.schemaDriver();
    if (schema) {
      const recordsToSet = items.map((item) => {
        const rawKeys = (item.keys ?? item.columns) as Record<string, unknown> | undefined;
        const columns = validateColumnValues(schema.schema, rawKeys);
        return {
          key: item.key,
          value: serializeFast(item.value),
          columns,
          ttlMs: item.ttlMs,
        };
      });
      if (schema.setRecords) {
        await schema.setRecords(recordsToSet);
      } else {
        for (const item of recordsToSet) {
          await schema.setRecord(item.key, item.value, item.columns, item.ttlMs);
        }
      }
      await Promise.all(
        items.map((item) =>
          this.syncCacheOnWrite(
            this.cacheKey(String(item.key), true),
            item.value,
            item.ttlMs,
          ),
        ),
      );
      if (this.deps.hooks.has("afterWrite")) {
        for (const item of items) {
          await this.deps.hooks.run("afterWrite", {
            namespace: this.namespace,
            key: String(item.key),
            value: item.value as JsonValue,
            ttlMs: item.ttlMs,
          });
        }
      }
      await this.invalidateQueryCache();
      for (const item of items) {
        this.notifyWatch(String(item.key), item.value, "set");
      }
      this.deps.metrics?.recordWrite(performance.now() - start, true);
      return;
    }
    const driver = await this.deps.getDriver();
    const entries = items.map((item) => ({
      key: toPhysicalKey(this.deps.scope, String(item.key)),
      value: serializeFast(item.value),
      ttlMs: item.ttlMs,
    }));
    if (driver.setMany) {
      await driver.setMany(entries);
    } else {
      for (const entry of entries) await driver.set(entry.key, entry.value, entry.ttlMs);
    }
    await Promise.all(
      items.map((item) =>
        this.syncCacheOnWrite(
          toPhysicalKey(this.deps.scope, String(item.key)),
          item.value,
          item.ttlMs,
        ),
      ),
    );
    if (this.deps.hooks.has("afterWrite")) {
      for (const item of items) {
        await this.deps.hooks.run("afterWrite", {
          namespace: this.namespace,
          key: String(item.key),
          value: item.value as JsonValue,
          ttlMs: item.ttlMs,
        });
      }
    }
    await this.invalidateQueryCache();
    for (const item of items) {
      this.notifyWatch(String(item.key), item.value, "set");
    }
    this.deps.metrics?.recordWrite(performance.now() - start, true);
  }

  async deleteMany(keys: (string | number)[]): Promise<number> {
    for (const k of keys) assertPrimitiveKey(k);
    if (keys.length === 0) return 0;
    const start = performance.now();
    await this.flushPendingBatchIfAny();
    if (this.softDeleteEnabled) {
      let count = 0;
      for (const key of keys) {
        if (await this.delete(key)) count++;
      }
      return count;
    }
    const schema = await this.schemaDriver();
    if (schema) {
      let count = 0;
      if (schema.deleteRecords) {
        count = await schema.deleteRecords(keys);
      } else {
        for (const key of keys) {
          if (await this.delete(key)) count++;
        }
      }
      await Promise.all(
        keys.map((key) => this.syncCacheOnWrite(this.cacheKey(String(key), true), undefined)),
      );
      if (count > 0) {
        await this.invalidateQueryCache();
        for (const key of keys) {
          this.notifyWatch(String(key), undefined, "delete");
        }
      }
      this.deps.metrics?.recordDelete(performance.now() - start, count > 0);
      return count;
    }
    const driver = await this.deps.getDriver();
    const strKeys = keys.map(String);
    const physicalKeys = strKeys.map((key) => toPhysicalKey(this.deps.scope, key));
    const count = driver.deleteMany
      ? await driver.deleteMany(physicalKeys)
      : await physicalKeys.reduce(
          async (acc, key) => (await acc) + ((await driver.delete(key)) ? 1 : 0),
          Promise.resolve(0),
        );
    await Promise.all(physicalKeys.map((key) => this.syncCacheOnWrite(key, undefined)));
    if (count > 0) {
      await this.invalidateQueryCache();
      for (const k of strKeys) {
        this.notifyWatch(k, undefined, "delete");
      }
    }
    this.deps.metrics?.recordDelete(performance.now() - start, count > 0);
    return count;
  }

  async getByPrefix(prefix: string): Promise<{ key: string; value: Value }[]> {
    await this.flushPendingBatchIfAny();
    const schema = await this.schemaDriver();
    if (schema) {
      throw new KvdbError(
        "UNSUPPORTED",
        "Prefix scan operations (getByPrefix) are not supported on physical schema tables; use find() instead.",
      );
    }
    const driver = await this.deps.getDriver();
    const physicalPrefix = toPhysicalPrefix(this.deps.scope, prefix);
    const entries = await driver.getByPrefix(physicalPrefix);
    const mapped = entries.map((entry) => ({
      key: toUserKey(this.deps.scope, entry.key),
      value: deserialize<Value>(entry.value),
    }));
    return this.softDeleteEnabled
      ? mapped.filter((item) => !isSoftDeletedValue(item.value))
      : mapped;
  }

  async deleteByPrefix(prefix: string): Promise<number> {
    await this.flushPendingBatchIfAny();
    const schema = await this.schemaDriver();
    if (schema) {
      throw new KvdbError(
        "UNSUPPORTED",
        "Prefix scan operations (deleteByPrefix) are not supported on physical schema tables; use find() instead.",
      );
    }
    if (this.softDeleteEnabled) {
      const live = await this.getByPrefix(prefix);
      let count = 0;
      for (const item of live) {
        if (await this.delete(item.key)) count++;
      }
      return count;
    }
    const driver = await this.deps.getDriver();
    const physicalPrefix = toPhysicalPrefix(this.deps.scope, prefix);
    const count = await driver.deleteByPrefix(physicalPrefix);
    if (count > 0) {
      if (this.deps.cache) {
        await this.deps.cache.deleteByPrefix(physicalPrefix);
      }
      await this.invalidateQueryCache();
    }
    return count;
  }

  private async flushPendingBatchIfAny(): Promise<void> {
    if (this.inTransaction) return;
    if (this.writeBatcher && (this.writeBatcher.pendingCount > 0 || this.writeBatcher.isFlushingNow)) {
      await this.writeBatcher.flush();
    }
  }

  private withSoftDeleteSelect(query: FindQuery): FindQuery {
    if (!query.select || query.select.length === 0) return query;
    if (!this.softDeleteEnabled || query.includeDeleted || query.select.includes("_deletedAt")) {
      return query;
    }
    return { ...query, select: [...query.select, "_deletedAt"] };
  }

  private prepareSchemaQuery(query: FindQuery, schema: TableSchema) {
    const effective = this.withSoftDeleteSelect(query);
    const mergedWhere = {
      ...(effective.where ?? {}),
      ...(effective.columns ? { columns: effective.columns } : {}),
    };
    return {
      whereNode: parseSchemaWhere(mergedWhere, schema),
      findOpts: parseFindOptions(effective, schema),
    };
  }

  private async prepareKvQuery(query: FindQuery) {
    const effective = this.withSoftDeleteSelect(query);
    const whereParsed = parseWhere(effective.where);
    const findOpts = parseFindOptions(effective);
    return this.deps.hooks.has("beforeQuery")
      ? await this.deps.hooks.run("beforeQuery", {
          namespace: this.namespace,
          where: whereParsed,
          options: findOpts,
        })
      : {
          namespace: this.namespace,
          where: whereParsed,
          options: findOpts,
        };
  }

  /**
   * Return query execution diagnostics without scanning stored rows.
   */
  async explain(query: FindQuery = {}): Promise<QueryExplainResult> {
    const driver = await this.deps.getDriver();
    const schema = await this.schemaDriver();
    const effective = this.withSoftDeleteSelect(query);
    let whereAst: QueryNode;
    let findOpts;
    if (schema) {
      const mergedWhere = {
        ...(effective.where ?? {}),
        ...(effective.columns ? { columns: effective.columns } : {}),
      };
      whereAst = parseSchemaWhere(mergedWhere, schema.schema);
      findOpts = parseFindOptions(effective, schema.schema);
    } else {
      whereAst = parseWhere(effective.where);
      findOpts = parseFindOptions(effective);
    }

    const usedCols = new Set<string>();
    collectColumnNames(whereAst, usedCols);
    if (findOpts.sort) {
      for (const s of findOpts.sort) {
        if (s.path.sourceKind === "column") usedCols.add(s.path.source);
      }
    }

    const sortLen = findOpts.sort?.length ?? 0;
    const hasCustomSort = sortLen > 0;
    const isPgOrMysql = driver.provider === "postgres" || driver.provider === "mysql";
    const willUseKeysetCursor =
      isPgOrMysql && (sortLen === 0 || (sortLen === 1 && (findOpts.offset ?? 0) === 0));

    let compiled: QueryExplainResult["compiled"];
    if (driver.provider === "sqlite") {
      const frag = compileWhere(whereAst, new SqliteDialect("value"));
      compiled = { sql: frag.sql, paramsCount: frag.params.length };
    } else if (driver.provider === "postgres") {
      const frag = compileWhere(whereAst, new PostgresDialect("value"));
      compiled = { sql: frag.sql, paramsCount: frag.params.length };
    } else if (driver.provider === "mysql") {
      const frag = compileWhere(whereAst, new MysqlDialect("value"));
      compiled = { sql: frag.sql, paramsCount: frag.params.length };
    } else if (driver.provider === "mongodb") {
      compiled = { mongoFilter: compileMongoFilter(whereAst) };
    }

    const pendingCount = this.writeBatcher?.pendingCount ?? 0;
    const queryCacheHitPossible = Boolean(
      this.queryCacheEnabled &&
      this.deps.cache &&
      !this.inTransaction &&
      pendingCount === 0 &&
      !(this.writeBatcher?.isFlushingNow ?? false),
    );

    return {
      provider: driver.provider,
      namespace: this.namespace,
      tableType: schema ? "schema" : "kv",
      queryCacheEnabled: this.queryCacheEnabled,
      queryCacheHitPossible,
      pendingBatchCount: pendingCount,
      willFlushBatch: pendingCount > 0 || (this.writeBatcher?.isFlushingNow ?? false),
      hasCustomSort,
      usedPhysicalColumns: Array.from(usedCols),
      pushedDownSelect: findOpts.select,
      willUseKeysetCursor,
      whereAst,
      compiled,
    };
  }

  private shouldSkipSoftDeleted(val: unknown, includeDeleted?: boolean): boolean {
    return Boolean(this.softDeleteEnabled && !includeDeleted && isSoftDeletedValue(val));
  }

  async find(query: FindQuery = {}): Promise<{ key: string; value: Value }[]> {
    const start = performance.now();
    await this.flushPendingBatchIfAny();
    const selectPaths = parseSelectPaths(query.select);
    const qKey = await this.queryCacheKey("find", query);

    if (qKey && this.deps.cache) {
      const cached = await this.deps.cache.get<{ key: string; value: Value }[]>(qKey);
      if (cached !== undefined) {
        this.deps.metrics?.recordCache(true);
        this.deps.metrics?.recordRead(performance.now() - start, cached.length > 0);
        return cached;
      }
      this.deps.metrics?.recordCache(false);
    }

    const filterSoftDeleted = this.softDeleteEnabled && !query.includeDeleted;
    const needsPostPagination =
      filterSoftDeleted && (query.limit !== undefined || query.offset !== undefined);

    let result: { key: string; value: Value }[];
    if (needsPostPagination) {
      const collected: { key: string; value: Value }[] = [];
      let skipped = 0;
      const offset = query.offset ?? 0;
      const limit = query.limit;
      for await (const item of this.findCursor({
        where: query.where,
        columns: query.columns,
        sort: query.sort,
        includeDeleted: query.includeDeleted,
        select: query.select,
      })) {
        if (skipped < offset) {
          skipped++;
          continue;
        }
        collected.push(item);
        if (limit !== undefined && collected.length >= limit) break;
      }
      result = collected;
    } else {
      const schema = await this.schemaDriver();
      if (schema) {
        const { whereNode, findOpts } = this.prepareSchemaQuery(query, schema.schema);
        const rows = await schema.find(whereNode, findOpts);
        result = rows.map((row) => ({ key: String(row.key), value: deserialize<Value>(row.value) }));
      } else {
        const driver = await this.deps.getDriver();
        const parsed = await this.prepareKvQuery(query);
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
        result = entries.map((entry) => ({
          key: toUserKey(this.deps.scope, entry.key),
          value: deserialize<Value>(entry.value),
        }));
      }

      if (filterSoftDeleted) {
        result = result.filter((item) => !isSoftDeletedValue(item.value));
      }
      if (selectPaths) {
        result = result.map((item) => ({
          key: item.key,
          value: projectValue(item.value, selectPaths),
        }));
      }
    }

    if (qKey && this.deps.cache) {
      await this.deps.cache.set(qKey, result, this.queryCacheTtlMs);
    }
    this.deps.metrics?.recordRead(performance.now() - start, result.length > 0);
    return result;
  }

  /**
   * Stream matching entries using an async generator (constant O(1) heap memory).
   */
  async *findCursor(
    query: FindQuery = {},
  ): AsyncGenerator<{ key: string; value: Value }, void, unknown> {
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
      const { whereNode, findOpts } = this.prepareSchemaQuery(effectiveQuery, schema.schema);
      const iterable = schema.findCursor
        ? schema.findCursor(whereNode, findOpts)
        : await schema.find(whereNode, findOpts);
      for await (const row of iterable) {
        const val = deserialize<Value>(row.value);
        if (this.shouldSkipSoftDeleted(val, query.includeDeleted)) continue;
        if (needsPostPagination) {
          if (skipped < offset) {
            skipped++;
            continue;
          }
          yield { key: String(row.key), value: projectValue(val, selectPaths) };
          yielded++;
          if (limit !== undefined && yielded >= limit) break;
        } else {
          yield { key: String(row.key), value: projectValue(val, selectPaths) };
        }
      }
      return;
    }

    const driver = await this.deps.getDriver();
    const parsed = await this.prepareKvQuery(effectiveQuery);
    const prefix = namespacePrefix(this.deps.scope);
    const iterable = driver.findCursor
      ? driver.findCursor(parsed.where, parsed.options, prefix)
      : await driver.find(parsed.where, parsed.options, prefix);
    for await (const entry of iterable) {
      const val = deserialize<Value>(entry.value);
      if (this.shouldSkipSoftDeleted(val, query.includeDeleted)) continue;
      if (needsPostPagination) {
        if (skipped < offset) {
          skipped++;
          continue;
        }
        yield { key: toUserKey(this.deps.scope, entry.key), value: projectValue(val, selectPaths) };
        yielded++;
        if (limit !== undefined && yielded >= limit) break;
      } else {
        yield {
          key: toUserKey(this.deps.scope, entry.key),
          value: projectValue(val, selectPaths),
        };
      }
    }
    if (this.deps.hooks.has("afterQuery")) {
      await this.deps.hooks.run("afterQuery", parsed);
    }
  }

  /**
   * Count records matching a query filter with native database-level aggregation.
   */
  async count(query: FindQuery = {}): Promise<number> {
    const start = performance.now();
    await this.flushPendingBatchIfAny();
    const qKey = await this.queryCacheKey("count", query);

    if (qKey && this.deps.cache) {
      const cached = await this.deps.cache.get<number>(qKey);
      if (cached !== undefined) {
        this.deps.metrics?.recordCache(true);
        this.deps.metrics?.recordRead(performance.now() - start, true);
        return cached;
      }
      this.deps.metrics?.recordCache(false);
    }

    let total = 0;
    if (this.softDeleteEnabled && !query.includeDeleted) {
      for await (const _item of this.findCursor({
        where: query.where,
        columns: query.columns,
        includeDeleted: false,
      })) {
        total++;
      }
    } else {
      const schema = await this.schemaDriver();
      if (schema) {
        const { whereNode } = this.prepareSchemaQuery(query, schema.schema);
        total = schema.count
          ? await schema.count(whereNode)
          : (await schema.find(whereNode)).length;
      } else {
        const driver = await this.deps.getDriver();
        const whereParsed = parseWhere(query.where);
        total = driver.count
          ? await driver.count(whereParsed, namespacePrefix(this.deps.scope))
          : (await driver.find(whereParsed, undefined, namespacePrefix(this.deps.scope))).length;
      }
    }

    if (qKey && this.deps.cache) {
      await this.deps.cache.set(qKey, total, this.queryCacheTtlMs);
    }
    this.deps.metrics?.recordRead(performance.now() - start, true);
    return total;
  }

  async findRecords(query: FindQuery = {}): Promise<PhysicalRecord<Columns, Value>[]> {
    const start = performance.now();
    await this.flushPendingBatchIfAny();
    const selectPaths = parseSelectPaths(query.select);
    const qKey = await this.queryCacheKey("records", query);

    if (qKey && this.deps.cache) {
      const cached = await this.deps.cache.get<PhysicalRecord<Columns, Value>[]>(qKey);
      if (cached !== undefined) {
        this.deps.metrics?.recordCache(true);
        this.deps.metrics?.recordRead(performance.now() - start, cached.length > 0);
        return cached;
      }
      this.deps.metrics?.recordCache(false);
    }

    const filterSoftDeleted = this.softDeleteEnabled && !query.includeDeleted;
    const needsPostPagination =
      filterSoftDeleted && (query.limit !== undefined || query.offset !== undefined);

    let records: PhysicalRecord<Columns, Value>[];
    if (needsPostPagination) {
      const collected: PhysicalRecord<Columns, Value>[] = [];
      let skipped = 0;
      const offset = query.offset ?? 0;
      const limit = query.limit;
      for await (const rec of this.findRecordsCursor({
        where: query.where,
        columns: query.columns,
        sort: query.sort,
        includeDeleted: query.includeDeleted,
        select: query.select,
      })) {
        if (skipped < offset) {
          skipped++;
          continue;
        }
        collected.push(rec);
        if (limit !== undefined && collected.length >= limit) break;
      }
      records = collected;
    } else {
      const schema = await this.schemaDriver();
      if (!schema) {
        const items = await this.find(query);
        records = items.map((item) => ({
          key: item.key as any,
          columns: {} as Partial<Columns>,
          keys: {} as Partial<Columns>,
          value: item.value,
        }));
      } else {
        const { whereNode, findOpts } = this.prepareSchemaQuery(query, schema.schema);
        const rows = await schema.find(whereNode, findOpts);
        records = rows.map((row) => ({
          key: row.key as any,
          columns: row.columns as Partial<Columns>,
          keys: row.columns as Partial<Columns>,
          value: deserialize<Value>(row.value),
        }));
        if (filterSoftDeleted) {
          records = records.filter((rec) => !isSoftDeletedValue(rec.value));
        }
        if (selectPaths) {
          records = records.map((rec) => ({
            ...rec,
            value: projectValue(rec.value, selectPaths),
          }));
        }
      }
    }

    if (qKey && this.deps.cache) {
      await this.deps.cache.set(qKey, records, this.queryCacheTtlMs);
    }
    this.deps.metrics?.recordRead(performance.now() - start, records.length > 0);
    return records;
  }

  /**
   * Stream matching physical records using an async generator (constant O(1) heap memory).
   */
  async *findRecordsCursor(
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
    if (!schema) {
      for await (const item of this.findCursor(query)) {
        yield {
          key: item.key as any,
          columns: {} as Partial<Columns>,
          keys: {} as Partial<Columns>,
          value: item.value,
        };
      }
      return;
    }

    const { whereNode, findOpts } = this.prepareSchemaQuery(effectiveQuery, schema.schema);
    const iterable = schema.findCursor
      ? schema.findCursor(whereNode, findOpts)
      : await schema.find(whereNode, findOpts);
    for await (const row of iterable) {
      const val = deserialize<Value>(row.value);
      if (this.shouldSkipSoftDeleted(val, query.includeDeleted)) continue;
      if (needsPostPagination) {
        if (skipped < offset) {
          skipped++;
          continue;
        }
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
  }

  async getRecord(key: string | number): Promise<PhysicalRecord<Columns, Value> | undefined> {
    assertPrimitiveKey(key);
    if (this.writeBatcher && (this.writeBatcher.pendingCount > 0 || this.writeBatcher.isFlushingNow)) {
      await this.writeBatcher.flush();
    }
    const schema = await this.schemaDriver();
    if (!schema) {
      const value = await this.get(key);
      return value === undefined ? undefined : { key: key as any, columns: {} as Partial<Columns>, keys: {} as Partial<Columns>, value };
    }
    const record = await schema.getRecord(key);
    if (!record) return undefined;
    const val = deserialize<Value>(record.value);
    if (this.softDeleteEnabled && val && typeof val === "object" && (val as any)._deletedAt !== undefined) {
      return undefined;
    }
    return {
      key: record.key as any,
      columns: record.columns as Partial<Columns>,
      keys: record.columns as Partial<Columns>,
      value: val,
    };
  }

  /**
   * Fast O(1) point lookup by any indexed secondary key.
   */
  async getBy(keyName: string, keyValue: unknown): Promise<PhysicalRecord<Columns, Value> | undefined> {
    if (this.writeBatcher && (this.writeBatcher.pendingCount > 0 || this.writeBatcher.isFlushingNow)) {
      await this.writeBatcher.flush();
    }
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
    const record = await schema.getRecordByKey(keyName, keyValue);
    if (!record) return undefined;
    const val = deserialize<Value>(record.value);
    if (this.softDeleteEnabled && isSoftDeletedValue(val)) {
      return undefined;
    }
    return {
      key: record.key as any,
      columns: record.columns as Partial<Columns>,
      keys: record.columns as Partial<Columns>,
      value: val,
    };
  }

  async ensureIndex(jsonPath: string): Promise<void> {
    const driver = await this.deps.getDriver();
    await driver.ensureIndex(jsonPath);
  }

  /**
   * Dynamically add a secondary key to this table and evolve underlying physical schema.
   */
  async addKey(name: string, definition: KeyDefinition): Promise<void> {
    if (this.writeBatcher) {
      await this.writeBatcher.flush();
    }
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
  }

  /**
   * Dynamically add an index to this table.
   */
  async addIndex(definition: TableIndexDefinition | MultiKeyIndexDefinition): Promise<void> {
    if (this.writeBatcher) {
      await this.writeBatcher.flush();
    }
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
    const initial = options.default ?? 0;
    let finalValue = 0;

    let pathSegments: string[] | undefined;
    if (options.path) {
      const parsed = parsePath(options.path);
      pathSegments = parsed.segments.map((seg) => {
        const segKey = "index" in seg ? String(seg.index) : seg.key;
        if (segKey === "__proto__" || segKey === "constructor" || segKey === "prototype") {
          throw new KvdbError("CONFIG", `Invalid path segment "${segKey}": prototype pollution prevention`);
        }
        return segKey;
      });
    }

    await this.update(
      key,
      (curr: any) => {
        if (pathSegments && pathSegments.length > 0) {
          const obj = (curr && typeof curr === "object" && !Array.isArray(curr)) ? { ...curr } : {};
          let target = obj;
          for (let i = 0; i < pathSegments.length - 1; i++) {
            const seg = pathSegments[i]!;
            if (!target[seg] || typeof target[seg] !== "object" || Array.isArray(target[seg])) {
              target[seg] = {};
            } else {
              target[seg] = { ...target[seg] };
            }
            target = target[seg];
          }
          const lastSeg = pathSegments[pathSegments.length - 1]!;
          const currentNum = typeof target[lastSeg] === "number"
            ? target[lastSeg]
            : (Number(target[lastSeg]) || initial);
          finalValue = currentNum + amount;
          target[lastSeg] = finalValue;
          return obj as Value;
        } else {
          const currentNum = typeof curr === "number"
            ? curr
            : (curr !== undefined && !Number.isNaN(Number(curr)) ? Number(curr) : initial);
          finalValue = currentNum + amount;
          return finalValue as unknown as Value;
        }
      },
      {
        upsert: true,
        ttlMs: options.ttlMs,
        default: (options.path ? {} : initial) as any,
      },
    );

    return finalValue;
  }

  /**
   * Atomically decrement a numeric value or nested JSON property.
   */
  async decrement(
    key: string | number,
    amount: number = 1,
    options: { path?: string; ttlMs?: number; default?: number } = {},
  ): Promise<number> {
    return this.increment(key, -amount, options);
  }

  /**
   * Return a standards-compliant Keyv / Cache-Manager storage adapter view of this table.
   */
  asKeyv(): KeyvStoreAdapter<Value> {
    return createKeyvAdapter(this);
  }

  /**
   * Listen to real-time mutations on a specific key or "*" for all keys in this table.
   */
  async watch(
    key: string,
    handler: (event: TableWatchEvent<Value>) => void | Promise<void>,
  ): Promise<Subscription> {
    const ps = this.deps.getPubSub?.(true);
    if (!ps) {
      throw new KvdbError("UNSUPPORTED", "PubSub is not enabled on this KVDB instance.");
    }
    const channel = key === "*"
      ? `_watch:${this.namespace}:*`
      : `_watch:${this.namespace}:${key}`;
    return ps.subscribe<TableWatchEvent<Value>>(channel, handler);
  }

  /**
   * Write an arbitrarily large binary or string object chunked across standard KV records.
   */
  async putBlob(
    key: string,
    data: Buffer | Uint8Array | string,
    options?: BlobOptions,
  ): Promise<BlobMeta> {
    return BlobStorage.putBlob(this, key, data, options);
  }

  /**
   * Stream an arbitrarily large payload into chunked storage without buffering the entire payload in RAM.
   */
  async putBlobStream(
    key: string,
    stream: AsyncIterable<Buffer | Uint8Array | string>,
    options?: BlobOptions,
  ): Promise<BlobMeta> {
    return BlobStorage.putBlobStream(this, key, stream, options);
  }

  /**
   * Retrieve and reassemble all chunks of a large blob into a contiguous Buffer.
   */
  async getBlob(key: string): Promise<Buffer | undefined> {
    return BlobStorage.getBlob(this, key);
  }

  /**
   * Stream chunks of a stored blob sequentially without buffering the entire blob in RAM.
   */
  getBlobStream(key: string): AsyncGenerator<Buffer, void, unknown> {
    return BlobStorage.getBlobStream(this, key);
  }

  /**
   * Get metadata and chunk breakdown of a stored blob.
   */
  async getBlobMeta(key: string): Promise<BlobMeta | undefined> {
    return BlobStorage.getBlobMeta(this, key);
  }

  /**
   * Delete a stored blob and all its slice chunks.
   */
  async deleteBlob(key: string): Promise<boolean> {
    return BlobStorage.deleteBlob(this, key);
  }
}


/** Apply an {@link UpdatePatch} to the current value (see {@link Table.update}). */
function applyPatch<Value>(current: Value, patch: UpdatePatch<Value>): Value {
  if (typeof patch === "function") {
    return (patch as (current: Value) => Value)(current);
  }
  const base = current !== undefined ? current : ({} as Value);
  if (!isPlainObject(base) || !isPlainObject(patch)) {
    throw new KvdbError(
      "QUERY",
      "An object patch requires both the stored value and the patch to be plain " +
        "objects; use the function form `(current) => next` for other shapes",
    );
  }
  const safePatch: Record<string, unknown> = {};
  for (const k of Object.keys(patch as Record<string, unknown>)) {
    if (k === "__proto__" || k === "constructor" || k === "prototype") continue;
    safePatch[k] = (patch as Record<string, unknown>)[k];
  }
  return { ...base, ...safePatch } as Value;
}


function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** Remaining TTL (relative ms) from an absolute expiry, or `undefined` if none. */
function ttlFromExpiry(expiresAt?: number): number | undefined {
  if (expiresAt === undefined) return undefined;
  const remaining = expiresAt - Date.now();
  return remaining > 0 ? remaining : 0;
}

function safeClone<T>(val: T): T {
  if (val === null || typeof val !== "object") return val;
  if (typeof globalThis.structuredClone === "function") {
    try {
      return globalThis.structuredClone(val);
    } catch {
      // Fallback for non-cloneable objects
    }
  }
  return deserialize<T>(serializeFast(val as JsonValue));
}

function canonicalQueryString(query: FindQuery): string {
  return stableStringify(query);
}

function assertPrimitiveKey(key: unknown): void {
  if (typeof key !== "string" && (typeof key !== "number" || !Number.isFinite(key))) {
    throw new KvdbQueryError(`Invalid key type: expected string or finite number, got ${typeof key}`);
  }
}

function collectColumnNames(node: QueryNode, out: Set<string>): void {
  switch (node.kind) {
    case "cmp":
    case "exists":
      if (node.path.sourceKind === "column") out.add(node.path.source);
      return;
    case "elemMatch":
      if (node.path.sourceKind === "column") out.add(node.path.source);
      collectColumnNames(node.child, out);
      return;
    case "not":
      collectColumnNames(node.child, out);
      return;
    case "and":
    case "or":
    case "nor":
      for (const child of node.children) collectColumnNames(child, out);
      return;
    case "true":
      return;
  }
}

