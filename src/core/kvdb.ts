// KVDB — a single database instance (docs/SPEC.md §2, docs/ARCHITECTURE.md §3).
//
// Responsibilities: choose a driver factory from config, connect lazily (the
// first operation triggers connection — no explicit connect() required), hand
// Tables a resolver for the connected driver, own the optional shared cache,
// and tear everything down on close().
//
// Multiple KVDB instances coexist independently (db1, db2): each owns its own
// factory, connection, and cache.

import { AsyncLocalStorage } from "node:async_hooks";
import { performance } from "node:perf_hooks";
import type { Driver, DriverCapabilities, DriverFactory, ProviderName } from "../drivers/types.js";
import { SqliteDriverFactory } from "../drivers/sqlite/sqlite-driver.js";
import { PostgresDriverFactory } from "../drivers/postgres/postgres-driver.js";
import { MongoDriverFactory } from "../drivers/mongodb/mongodb-driver.js";
import { RedisDriverFactory } from "../drivers/redis/redis-driver.js";
import { MysqlDriverFactory } from "../drivers/mysql/mysql-driver.js";
import { Cache } from "../cache/cache.js";
import type { CacheOptions } from "../cache/cache.js";
import { Table } from "./table.js";
import { HookRuntime } from "../plugins/runtime.js";
import type { Plugin } from "../plugins/types.js";
import { AutoIndexManager } from "./auto-index.js";
import type { JsonValue } from "../types/json.js";
import { KvdbConfigError, KvdbConnectionError, KvdbUnsupportedError } from "./errors.js";
import type {
  TableSchema,
  MultiKeySchema,
  KeyDefinition,
  TableIndexDefinition,
  MultiKeyIndexDefinition,
  InferSchemaColumns,
} from "./table-schema.js";
import { schemasEqual } from "./table-schema.js";
import { resolveAutoBatchOptions } from "./batcher.js";
import type { AutoBatchOptions } from "./batcher.js";
import { Queue } from "../queue/queue.js";
import { Worker } from "../queue/worker.js";
import type { QueueOptions, WorkerOptions, JobProcessor } from "../queue/types.js";
import { LockManager } from "../lock/lock.js";
import type { LockHandle, LockOptions } from "../lock/types.js";
import { RateLimiter } from "../limiter/rate-limiter.js";
import type { RateLimiterOptions } from "../limiter/types.js";
import { IdempotencyManager } from "../idempotency/idempotent.js";
import type { IdempotentOptions } from "../idempotency/types.js";
import { PubSubManager } from "../pubsub/pubsub.js";
import type { PubSubOptions } from "../pubsub/types.js";
import { MetricsCollector } from "../metrics/metrics.js";
import type { DatabaseMetrics, SlowQueryHandler } from "../metrics/types.js";


/** Driver names accepted in config (mirrors docs/SPEC.md and the README). */
export type KVDBDriverName = "sqlite" | "postgresql" | "mongodb" | "redis" | "mysql";

/** Unified connection pool shortcuts mapped across SQL/Mongo/Redis drivers. */
export interface KVDBPoolConfig {
  maxConnections?: number;
  connectTimeoutMs?: number;
  idleTimeoutMs?: number;
}

export interface KvdbStatsSnapshot {
  provider: ProviderName;
  closed: boolean;
  capabilities: DriverCapabilities;
  tables: Array<{
    name: string;
    isInternal: boolean;
    softDelete: boolean;
    pendingWrites: number;
    hasSchema: boolean;
  }>;
  pendingWrites: number;
  activeWorkers: number;
  metrics: DatabaseMetrics;
}

export interface KVDBOptions {
  /** Driver backend. Optional when `url` is provided (inferred from URL scheme; defaults to "sqlite"). */
  driver?: KVDBDriverName;
  /** Connection string (Postgres/Mongo/MySQL/Redis) or file path / ":memory:" (SQLite). */
  url?: string;
  /** Prefix applied to every physical key/table. Default "". */
  tablePrefix?: string;
  /** SQLite physical table name. Default "kvdb_kv". */
  table?: string;
  /**
   * JSON value paths to index when the backend is first connected
   * (e.g. ["profile.age", "status"]). Default: none — the key is the primary
   * key, and no value/JSON index is created unless you opt in here (or via
   * `autoIndex` / `table.ensureIndex`).
   */
  indexes?: string[];
  /** Optional cache: pass options to build one, or a pre-built Cache instance. */
  cache?: CacheOptions | Cache;
  /** Plugins registered at construction; their hooks fire on every Table op. */
  plugins?: Plugin[];
  /**
   * Auto-create an index for a JSON path once it has been queried `threshold`
   * times. OFF by default (implicit DDL is opt-in). `true` uses a threshold of 25.
   */
  autoIndex?: boolean | { threshold: number };
  /**
   * If set, periodically delete expired entries (ms). The timer is unref'd so it
   * never keeps the process alive, and is cleared on close().
   */
  ttlCleanupIntervalMs?: number;
  /** Global micro-batch write & coalescing configuration. */
  autoBatch?: boolean | AutoBatchOptions;
  /**
   * Driver connection pool / client tuning options (max, timeout, ssl, etc.).
   * Passed through to the underlying pool or client.
   */
  pool?: Record<string, unknown>;
  /** Unified cross-driver pool sizing & timeout shortcuts (overridden by `pool` if duplicated). */
  poolConfig?: KVDBPoolConfig;
  /** Threshold in milliseconds above which slow operations invoke `onSlowQuery`. */
  slowQueryMs?: number;
  /** Callback invoked when read/write/delete operations exceed `slowQueryMs`. */
  onSlowQuery?: SlowQueryHandler;
  /**
   * Automatically register process exit hooks (SIGTERM, SIGINT, beforeExit)
   * to guarantee in-memory batches are flushed and connections cleanly closed.
   * Default: false.
   */
  gracefulShutdown?: boolean;
}

export interface TableOptions<Columns extends Record<string, unknown> = Record<string, unknown>> {
  /** Per-table cache; overrides the instance cache for this namespace, or `false` to disable. */
  cache?: CacheOptions | Cache | false;
  schema?: TableSchema<Columns> | MultiKeySchema<Columns> | TableSchema<any> | MultiKeySchema<any>;
  /** Per-table micro-batch write & coalescing configuration (overrides global). */
  autoBatch?: boolean | AutoBatchOptions;
  /** Query result caching configuration. */
  queryCache?: boolean | import("./table.js").QueryCacheOptions;
  /** Enable logical soft delete. Default: false. */
  softDelete?: boolean;
  /** Internal SDK table flag (skips user hooks). */
  internal?: boolean;
}

export interface AlterTableOptions {
  addKeys?: Record<string, KeyDefinition>;
  addIndexes?: (TableIndexDefinition | MultiKeyIndexDefinition)[];
}

export class KVDB {
  private readonly factory: DriverFactory;
  private readonly tablePrefix: string;
  private readonly cache: Cache | undefined;
  private readonly hooks: HookRuntime;
  private readonly autoIndex: AutoIndexManager | undefined;
  private readonly ttlCleanupIntervalMs: number | undefined;
  private readonly autoBatch: boolean | AutoBatchOptions | undefined;
  private readonly tableCache = new Map<string, Table<any, any>>();
  private readonly queueCache = new Map<string, Queue<any, any>>();
  private readonly txStateStorage = new AsyncLocalStorage<{
    onCommitInvalidations: Array<() => Promise<void>>;
  }>();
  private lockManager?: LockManager;
  private idempotencyManager?: IdempotencyManager;
  private pubsubManager?: PubSubManager;
  readonly metrics = new MetricsCollector();
  private readonly activeWorkers = new Set<Worker<any, any>>();
  private driverPromise: Promise<Driver> | undefined;
  private cleanupTimer: ReturnType<typeof setInterval> | undefined;
  private exitHookRegistered = false;
  private closing = false;
  private closed = false;
  private closePromise: Promise<void> | undefined;
  private readonly boundShutdown = () => {
    void this.close();
  };

  constructor(options: KVDBOptions = {}) {
    if (
      options.ttlCleanupIntervalMs !== undefined &&
      (!Number.isFinite(options.ttlCleanupIntervalMs) || options.ttlCleanupIntervalMs <= 0)
    ) {
      throw new KvdbConfigError("ttlCleanupIntervalMs must be a positive finite number");
    }
    if (
      options.slowQueryMs !== undefined &&
      (!Number.isFinite(options.slowQueryMs) || options.slowQueryMs < 0)
    ) {
      throw new KvdbConfigError("slowQueryMs must be a non-negative finite number");
    }
    const resolvedDriver = options.driver ?? (options.url ? detectDriverFromUrl(options.url) : "sqlite");
    const resolvedOptions: KVDBOptions & { driver: KVDBDriverName } = {
      ...options,
      driver: resolvedDriver,
    };
    this.factory = createDriverFactory(resolvedOptions);
    this.tablePrefix = options.tablePrefix ?? "";
    this.cache = options.cache ? toCache(options.cache) : undefined;
    this.hooks = new HookRuntime();
    for (const plugin of options.plugins ?? []) this.hooks.register(plugin);
    this.autoIndex = resolveAutoIndex(options.autoIndex);
    this.ttlCleanupIntervalMs = options.ttlCleanupIntervalMs;
    this.autoBatch = options.autoBatch;
    if (options.onSlowQuery) {
      this.metrics.configureSlowQuery(options.slowQueryMs ?? 100, options.onSlowQuery);
    }
    if (options.gracefulShutdown) {
      this.registerShutdownHooks();
    }
  }

  /**
   * Convenience factory that opens a KVDB instance directly from a connection URL,
   * file path (e.g. "./app.db"), ":memory:", or full KVDBOptions object.
   */
  static open(
    urlOrOptions: string | KVDBOptions = ":memory:",
    overrides: Omit<KVDBOptions, "url"> = {},
  ): KVDB {
    if (typeof urlOrOptions === "string") {
      return new KVDB({ ...overrides, url: urlOrOptions });
    }
    return new KVDB({ ...urlOrOptions, ...overrides });
  }

  /** Register OS process signal listeners (SIGTERM, SIGINT, beforeExit) for clean shutdown. */
  registerShutdownHooks(): void {
    if (this.exitHookRegistered) return;
    this.exitHookRegistered = true;
    process.once("SIGTERM", this.boundShutdown);
    process.once("SIGINT", this.boundShutdown);
    process.once("beforeExit", this.boundShutdown);
  }

  /** Unregister OS process signal listeners. */
  unregisterShutdownHooks(): void {
    if (!this.exitHookRegistered) return;
    this.exitHookRegistered = false;
    process.removeListener("SIGTERM", this.boundShutdown);
    process.removeListener("SIGINT", this.boundShutdown);
    process.removeListener("beforeExit", this.boundShutdown);
  }

  /** Create a namespaced Table. Values are typed via the `Value` parameter. */
  table<Value = JsonValue, Columns extends Record<string, unknown> = Record<string, unknown>>(
    namespace: string,
    options: TableOptions<Columns> = {},
  ): Table<Value, Columns> {
    if (this.closed || this.closing) {
      throw new KvdbConnectionError("KVDB instance is closed");
    }
    const isInternal = Boolean(options.internal) || namespace.startsWith("_kvdb_") || namespace.startsWith("__kvdb_");
    const cached = this.tableCache.get(namespace);
    if (cached) {
      if (isInternal !== cached.isInternal) {
        throw new KvdbConfigError(
          isInternal
            ? `Table "${namespace}" cannot be reopened as an internal table.`
            : `Table "${namespace}" is an internal coordination table and cannot be opened as a user table.`,
        );
      }
      if (options.schema) {
        if (!cached.schema) {
          throw new KvdbConfigError(`Table "${namespace}" is already opened as a basic KV table without schema.`);
        }
        if (!schemasEqual(cached.schema, options.schema)) {
          throw new KvdbConfigError(`Schema conflict for table "${namespace}".`);
        }
      }
      if (options.softDelete !== undefined && Boolean(options.softDelete) !== cached.softDeleteEnabled) {
        throw new KvdbConfigError(
          `Soft-delete configuration conflict for table "${namespace}" (already opened with softDelete=${cached.softDeleteEnabled}).`,
        );
      }
      return cached as Table<Value, Columns>;
    }

    const ownsCache = Boolean(!isInternal && options.cache && !(options.cache instanceof Cache));
    const cache = isInternal || options.cache === false
      ? undefined
      : (options.cache ? toCache(options.cache) : this.cache);
    const autoBatch = isInternal
      ? undefined
      : resolveAutoBatchOptions(options.autoBatch, this.autoBatch);
    const effectiveSchemaName = this.tablePrefix ? `${this.tablePrefix}${namespace}` : namespace;
    const hooks = isInternal ? new HookRuntime() : this.hooks;
    const tbl = new Table<Value, Columns>({
      getDriver: () => this.getDriver(),
      scope: { tablePrefix: this.tablePrefix, namespace },
      cache,
      ownsCache,
      hooks,
      autoIndex: isInternal ? undefined : this.autoIndex,
      schemaName: effectiveSchemaName,
      schema: options.schema,
      autoBatch,
      queryCache: isInternal ? false : options.queryCache,
      softDelete: options.softDelete,
      internal: isInternal,
      isInTransaction: () => this.txStateStorage.getStore() !== undefined,
      registerTxCacheInvalidation: (fn) => {
        this.txStateStorage.getStore()?.onCommitInvalidations.push(fn);
      },
      getPubSub: (createIfMissing = false) => (createIfMissing ? this.pubsub() : this.pubsubManager),
      metrics: this.metrics,
    });
    this.tableCache.set(namespace, tbl);
    return tbl;
  }

  /**
   * Open a strongly-typed table bound to a `defineSchema()` or schema definition,
   * automatically inferring physical column types in TypeScript.
   */
  schemaTable<
    Value = JsonValue,
    S extends MultiKeySchema<any, any> | TableSchema<any> = MultiKeySchema<any, any>,
  >(
    namespace: string,
    schema: S,
    options: Omit<TableOptions<InferSchemaColumns<S>>, "schema"> = {},
  ): Table<Value, InferSchemaColumns<S>> {
    return this.table<Value, InferSchemaColumns<S>>(namespace, {
      ...options,
      schema,
    });
  }

  /** Dynamically alter an existing schema table: add keys and/or indexes. */
  async alterTable(namespace: string, options: AlterTableOptions): Promise<void> {
    let tbl = this.tableCache.get(namespace);
    if (!tbl) {
      const driver = await this.getDriver();
      const effectiveSchemaName = this.tablePrefix ? `${this.tablePrefix}${namespace}` : namespace;
      let discoveredSchema: TableSchema | undefined;
      if (driver.openSchemaTable) {
        try {
          const opened = await driver.openSchemaTable(effectiveSchemaName, undefined);
          discoveredSchema = opened?.schema;
        } catch {
          // Not yet registered as a schema table; fall back to opening normally so Table.addKey throws a clear error
        }
      }
      tbl = this.table(namespace, discoveredSchema ? { schema: discoveredSchema } : {});
    }
    for (const [name, def] of Object.entries(options.addKeys ?? {})) {
      await tbl.addKey(name, def);
    }
    for (const idx of options.addIndexes ?? []) {
      await tbl.addIndex(idx);
    }
  }

  /**
   * Execute an async callback inside a backend ACID transaction.
   * All Table reads/writes invoked within `fn` share the same transaction
   * connection/session, flush/bypass micro-batching, and avoid polluting caches on rollback.
   */
  async transaction<T>(fn: () => Promise<T>): Promise<T> {
    const driver = await this.getDriver();
    if (!driver.transaction) {
      throw new KvdbUnsupportedError(
        `Interactive transactions are not supported by the "${driver.provider}" driver`,
      );
    }

    const existingStore = this.txStateStorage.getStore();
    if (existingStore) {
      return driver.transaction(fn);
    }

    for (const tbl of this.tableCache.values()) {
      await tbl.flush();
    }

    const txState = { onCommitInvalidations: [] as Array<() => Promise<void>> };
    const result = await driver.transaction(() => this.txStateStorage.run(txState, fn));
    if (txState.onCommitInvalidations.length > 0) {
      await Promise.all(txState.onCommitInvalidations.map((inv) => inv().catch(() => {})));
    }
    return result;
  }

  /**
   * Access or create a reliable task queue instance.
   */
  queue<Payload = unknown, Result = unknown>(
    name: string,
    options?: QueueOptions,
  ): Queue<Payload, Result> {
    if (this.closed || this.closing) {
      throw new KvdbConnectionError("KVDB instance is closed");
    }
    const existing = this.queueCache.get(name);
    if (existing) {
      return existing as Queue<Payload, Result>;
    }
    const q = new Queue<Payload, Result>(name, this, options);
    this.queueCache.set(name, q);
    return q;
  }

  /**
   * Create and register a task Worker for a given queue.
   */
  worker<Payload = unknown, Result = unknown>(
    queue: Queue<Payload, Result> | string,
    processor: JobProcessor<Payload, Result>,
    options?: WorkerOptions,
  ): Worker<Payload, Result> {
    const q = typeof queue === "string" ? this.queue<Payload, Result>(queue) : queue;
    const w = new Worker<Payload, Result>(q, processor, options);
    this.activeWorkers.add(w);
    w.once("closed", () => {
      this.activeWorkers.delete(w);
    });
    return w;
  }

  /**
   * Acquire a distributed lock across all supported database backends.
   */
  async acquireLock(key: string, options?: LockOptions): Promise<LockHandle | null> {
    if (!this.lockManager) {
      this.lockManager = new LockManager(this);
    }
    return this.lockManager.acquireLock(key, options);
  }

  /**
   * Execute an async function within a distributed lock scope.
   */
  async withLock<T>(
    key: string,
    fn: (handle: LockHandle) => Promise<T>,
    options?: LockOptions,
  ): Promise<T> {
    if (!this.lockManager) {
      this.lockManager = new LockManager(this);
    }
    return this.lockManager.withLock(key, fn, options);
  }

  /**
   * Create a Sliding Window Rate Limiter.
   */
  rateLimiter(options: RateLimiterOptions): RateLimiter {
    return new RateLimiter(this, options);
  }

  /**
   * Execute an operation idempotently with automatic concurrency collapsing and result caching.
   */
  async idempotent<T>(
    key: string,
    fn: () => Promise<T>,
    options?: IdempotentOptions,
  ): Promise<T> {
    if (!this.idempotencyManager) {
      this.idempotencyManager = new IdempotencyManager(this);
    }
    return this.idempotencyManager.idempotent(key, fn, options);
  }

  /**
   * Cross-instance Pub/Sub messaging and table event broadcast manager.
   */
  pubsub(options?: PubSubOptions): PubSubManager {
    if (!this.pubsubManager) {
      this.pubsubManager = new PubSubManager(this, options);
    }
    return this.pubsubManager;
  }

  /**
   * Current snapshot of operational metrics (reads, writes, deletes, cache hit ratio, latency).
   */
  getMetrics(): DatabaseMetrics {
    return this.metrics.getMetrics();
  }

  /**
   * Reset operational metrics counters and latency percentiles.
   */
  resetMetrics(): void {
    this.metrics.reset();
  }

  /** Delete a physical schema table and its registry metadata. */
  async dropTable(name: string): Promise<boolean> {
    const table = this.tableCache.get(name);
    const effectiveName = this.tablePrefix ? `${this.tablePrefix}${name}` : name;
    if (table) {
      await table.flush().catch(() => {});
    }
    const driver = await this.getDriver();
    const dropped = driver.dropSchemaTable
      ? (await driver.dropSchemaTable(effectiveName), true)
      : false;
    if (dropped && table) {
      this.tableCache.delete(name);
      if (
        table.cache &&
        table.cache !== this.cache &&
        !Array.from(this.tableCache.values()).some((other) => other.cache === table.cache)
      ) {
        await table.cache.close().catch(() => {});
      }
    }
    if (dropped && this.cache) {
      await this.cache.deleteByPrefix(`schema:${this.tablePrefix}${effectiveName}:`).catch(() => {});
      await this.cache.delete(`_qce:${this.tablePrefix}${name}`).catch(() => {});
    }
    return dropped;
  }

  /** Delete all currently-expired entries across the backend; returns the count. */
  async purgeExpired(): Promise<number> {
    return (await this.getDriver()).purgeExpired();
  }

  /** Force the connection to open now (otherwise it opens on first use). */
  async connect(): Promise<void> {
    await this.getDriver();
  }

  /** Native driver handle escape hatch (e.g. node:sqlite DatabaseSync). */
  async raw(): Promise<unknown> {
    return (await this.getDriver()).raw();
  }

  /**
   * Immediately flushes all buffered writes across all active tables.
   */
  async flush(): Promise<void> {
    await Promise.all(
      Array.from(this.tableCache.values()).map((t) => t.flush()),
    );
  }

  /** Inspect static & negotiated capabilities of the configured storage driver. */
  capabilities(): DriverCapabilities {
    return { ...this.factory.capabilities };
  }

  /** Snapshot current runtime statistics across active tables, queues, and metrics. */
  stats(): KvdbStatsSnapshot {
    const tables = Array.from(this.tableCache.entries()).map(([name, table]) => ({
      name,
      isInternal: table.isInternal,
      softDelete: table.softDeleteEnabled,
      pendingWrites: table.pendingBatchCount,
      hasSchema: Boolean(table.schema),
    }));
    const pendingWrites = tables.reduce((sum, item) => sum + item.pendingWrites, 0);
    return {
      provider: this.factory.provider,
      closed: this.closed || this.closing,
      capabilities: this.capabilities(),
      tables,
      pendingWrites,
      activeWorkers: this.activeWorkers.size,
      metrics: this.metrics.getMetrics(),
    };
  }

  /** Native `await using db = KVDB.open(...)` cleanup support. */
  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  async close(): Promise<void> {
    if (this.closePromise) {
      return this.closePromise;
    }
    this.closing = true;
    this.closePromise = (async () => {
      this.unregisterShutdownHooks();
      if (this.cleanupTimer !== undefined) {
        clearInterval(this.cleanupTimer);
        this.cleanupTimer = undefined;
      }
      // Stop all active queue workers
      if (this.activeWorkers.size > 0) {
        await Promise.allSettled(
          Array.from(this.activeWorkers).map((w) => w.close()),
        );
        this.activeWorkers.clear();
      }
      this.queueCache.clear();

      // Flush all active tables while the driver is still open
      await Promise.all(
        Array.from(this.tableCache.values()).map((t) => t.flush().catch(() => {})),
      );
      this.closed = true;

      // Discard any lingering batch timers/entries before clearing tables,
      // and close each distinct per-table cache once (avoid double-closing shared caches).
      const cachesToClose = new Set<Cache>();
      for (const table of this.tableCache.values()) {
        table.discardPendingBatch(new KvdbConnectionError("KVDB instance is closed"));
        if (table.cache && table.cache !== this.cache) {
          cachesToClose.add(table.cache);
        }
      }
      for (const c of cachesToClose) {
        await c.close().catch(() => {});
      }
      this.tableCache.clear();

      // Close instance-level shared cache
      if (this.cache) {
        await this.cache.close().catch(() => {});
      }

      // Close PubSub manager if active
      if (this.pubsubManager) {
        await this.pubsubManager.close().catch(() => {});
        this.pubsubManager = undefined;
      }

      if (this.driverPromise !== undefined) {
        const p = this.driverPromise;
        this.driverPromise = undefined;
        try {
          const driver = await p;
          await driver.close();
        } catch {
          // Driver connection may have rejected; ignore close on unestablished driver
        }
      }
    })();
    return this.closePromise;
  }

  /**
   * High-availability health probe for container orchestrators (e.g. Kubernetes Liveness/Readiness probes).
   * Verifies real driver round-trip connectivity.
   */
  async healthCheck(): Promise<{ ok: boolean; provider: string; latencyMs: number; error?: string }> {
    const start = performance.now();
    try {
      const driver = await this.getDriver();
      await driver.has("__kvdb_health_probe__");
      return {
        ok: true,
        provider: driver.provider,
        latencyMs: Number((performance.now() - start).toFixed(3)),
      };
    } catch (err) {
      const rawMessage = err instanceof Error ? err.message : String(err);
      const safeMessage = redactConnectionCredentials(rawMessage);
      return {
        ok: false,
        provider: this.factory.provider,
        latencyMs: Number((performance.now() - start).toFixed(3)),
        error: safeMessage,
      };
    }
  }

  /** Lazily connect once; subsequent callers await the same connection. */
  private getDriver(): Promise<Driver> {
    if (this.closed) {
      return Promise.reject(new KvdbConnectionError("KVDB instance is closed"));
    }
    if (this.driverPromise === undefined) {
      this.driverPromise = this.factory.connect().catch((err) => {
        this.driverPromise = undefined;
        if (this.cleanupTimer !== undefined) {
          clearInterval(this.cleanupTimer);
          this.cleanupTimer = undefined;
        }
        if (err instanceof Error) {
          const safeMsg = redactConnectionCredentials(err.message);
          if (safeMsg !== err.message) {
            throw new KvdbConnectionError(safeMsg);
          }
        }
        throw err;
      });
      if (this.ttlCleanupIntervalMs !== undefined) this.startCleanupTimer();
    }
    return this.driverPromise;
  }

  private startCleanupTimer(): void {
    this.cleanupTimer = setInterval(() => {
      // A failed periodic purge must not crash the process; it retries next tick.
      void this.purgeExpired().catch(() => {});
    }, this.ttlCleanupIntervalMs);
    // Don't let the cleanup timer keep the event loop (and process) alive.
    this.cleanupTimer.unref?.();
  }
}

function createDriverFactory(options: KVDBOptions & { driver: KVDBDriverName }): DriverFactory {
  const mergedPool = mergePoolConfig(options.driver, options.poolConfig, options.pool);
  switch (options.driver) {
    case "sqlite":
      return new SqliteDriverFactory({
        url: options.url ? normalizeSqliteUrl(options.url) : undefined,
        table: options.table,
        indexes: options.indexes,
      });
    case "postgresql":
      if (options.url === undefined) {
        throw new KvdbConfigError("The PostgreSQL driver requires a connection `url`.");
      }
      return new PostgresDriverFactory({
        url: options.url,
        table: options.table,
        indexes: options.indexes,
        poolOptions: mergedPool,
      });
    case "mongodb":
      if (options.url === undefined) {
        throw new KvdbConfigError("The MongoDB driver requires a connection `url`.");
      }
      return new MongoDriverFactory({
        url: options.url,
        collection: options.table,
        indexes: options.indexes,
        clientOptions: mergedPool,
      });
    case "redis":
      return new RedisDriverFactory({
        url: options.url,
        redisOptions: mergedPool,
      });
    case "mysql":
      if (options.url === undefined) {
        throw new KvdbConfigError("The MySQL driver requires a connection `url`.");
      }
      return new MysqlDriverFactory({
        url: options.url,
        table: options.table,
        indexes: options.indexes,
        poolOptions: mergedPool as any,
      });
    default: {
      const unknown: never = options.driver;
      throw new KvdbConfigError(`Unknown driver: ${JSON.stringify(unknown)}`);
    }
  }
}

export function detectDriverFromUrl(url: string): KVDBDriverName {
  const trimmed = url.trim().toLowerCase();
  if (trimmed.startsWith("postgres://") || trimmed.startsWith("postgresql://")) {
    return "postgresql";
  }
  if (trimmed.startsWith("mysql://") || trimmed.startsWith("mysql2://") || trimmed.startsWith("mariadb://")) {
    return "mysql";
  }
  if (trimmed.startsWith("mongodb://") || trimmed.startsWith("mongodb+srv://")) {
    return "mongodb";
  }
  if (trimmed.startsWith("redis://") || trimmed.startsWith("rediss://")) {
    return "redis";
  }
  if (trimmed.startsWith("sqlite://") || trimmed.startsWith("sqlite:")) {
    return "sqlite";
  }
  const schemeMatch = /^([a-z][a-z0-9+.-]*):\/\//i.exec(trimmed);
  if (schemeMatch) {
    throw new KvdbConfigError(
      `Unsupported database URL scheme "${schemeMatch[1]}://". Supported schemes: sqlite://, postgres://, postgresql://, mysql://, mysql2://, mariadb://, mongodb://, mongodb+srv://, redis://, rediss:// (or pass a local SQLite file path / ":memory:").`,
    );
  }
  return "sqlite";
}

function normalizeSqliteUrl(url: string): string {
  const trimmed = url.trim();
  if (trimmed === "sqlite::memory:" || trimmed === "sqlite://:memory:") {
    return ":memory:";
  }
  if (trimmed.startsWith("sqlite://")) {
    return trimmed.slice("sqlite://".length);
  }
  if (trimmed.startsWith("sqlite:")) {
    return trimmed.slice("sqlite:".length);
  }
  return url;
}

function mergePoolConfig(
  driver: KVDBDriverName,
  shortcut?: KVDBPoolConfig,
  rawPool?: Record<string, unknown>,
): Record<string, unknown> | undefined {
  if (!shortcut && !rawPool) return undefined;
  const mapped: Record<string, unknown> = {};
  if (shortcut) {
    if (driver === "postgresql") {
      if (shortcut.maxConnections !== undefined) mapped.max = shortcut.maxConnections;
      if (shortcut.connectTimeoutMs !== undefined) mapped.connectionTimeoutMillis = shortcut.connectTimeoutMs;
      if (shortcut.idleTimeoutMs !== undefined) mapped.idleTimeoutMillis = shortcut.idleTimeoutMs;
    } else if (driver === "mysql") {
      if (shortcut.maxConnections !== undefined) mapped.connectionLimit = shortcut.maxConnections;
      if (shortcut.connectTimeoutMs !== undefined) mapped.connectTimeout = shortcut.connectTimeoutMs;
      if (shortcut.idleTimeoutMs !== undefined) mapped.idleTimeout = shortcut.idleTimeoutMs;
    } else if (driver === "mongodb") {
      if (shortcut.maxConnections !== undefined) mapped.maxPoolSize = shortcut.maxConnections;
      if (shortcut.connectTimeoutMs !== undefined) mapped.connectTimeoutMS = shortcut.connectTimeoutMs;
      if (shortcut.idleTimeoutMs !== undefined) mapped.maxIdleTimeMS = shortcut.idleTimeoutMs;
    } else if (driver === "redis") {
      if (shortcut.connectTimeoutMs !== undefined) mapped.connectTimeout = shortcut.connectTimeoutMs;
    }
  }
  return { ...mapped, ...rawPool };
}

function toCache(value: CacheOptions | Cache): Cache {
  return value instanceof Cache ? value : new Cache(value);
}

function resolveAutoIndex(
  option: boolean | { threshold: number } | undefined,
): AutoIndexManager | undefined {
  if (!option) return undefined;
  const threshold = option === true ? 25 : option.threshold;
  if (typeof threshold !== "number" || !Number.isFinite(threshold) || threshold <= 0) {
    throw new KvdbConfigError("autoIndex.threshold must be a positive finite number");
  }
  return new AutoIndexManager(threshold);
}

function redactConnectionCredentials(message: string): string {
  return message
    // URL userinfo: scheme://[user:password|token]@host (preserves user: or : prefix)
    .replace(
      /([a-zA-Z][a-zA-Z0-9+.-]*:\/\/)([^:\s/@]*:)?[^\s]+@([^\s/@]+)/g,
      (_, scheme: string, userPart: string | undefined, host: string) =>
        `${scheme}${userPart ?? ""}***@${host}`,
    )
    // Query parameters or key=value credentials (password=, pass=, token=, secret=, auth=)
    .replace(/((?:^|[?&;\s"'])(?:password|pass|pwd|token|secret|auth)\s*[=:]\s*["']?)[^\s&;"']+/gi, "$1***");
}
