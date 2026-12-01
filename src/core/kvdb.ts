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
import type { Driver, DriverFactory } from "../drivers/types.js";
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
import type { DatabaseMetrics } from "../metrics/types.js";


/** Driver names accepted in config (mirrors docs/SPEC.md and the README). */
export type KVDBDriverName = "sqlite" | "postgresql" | "mongodb" | "redis" | "mysql";

export interface KVDBOptions {
  driver: KVDBDriverName;
  /** Connection string (Postgres/Mongo) or file path (SQLite). */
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
  private closed = false;
  private closePromise: Promise<void> | undefined;
  private readonly boundShutdown = () => {
    void this.close();
  };

  constructor(options: KVDBOptions) {
    if (
      options.ttlCleanupIntervalMs !== undefined &&
      (!Number.isFinite(options.ttlCleanupIntervalMs) || options.ttlCleanupIntervalMs <= 0)
    ) {
      throw new KvdbConfigError("ttlCleanupIntervalMs must be a positive finite number");
    }
    this.factory = createDriverFactory(options);
    this.tablePrefix = options.tablePrefix ?? "";
    this.cache = options.cache ? toCache(options.cache) : undefined;
    this.hooks = new HookRuntime();
    for (const plugin of options.plugins ?? []) this.hooks.register(plugin);
    this.autoIndex = resolveAutoIndex(options.autoIndex);
    this.ttlCleanupIntervalMs = options.ttlCleanupIntervalMs;
    this.autoBatch = options.autoBatch;
    if (options.gracefulShutdown) {
      this.registerShutdownHooks();
    }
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
    const isInternal = Boolean(options.internal) || namespace.startsWith("_kvdb_") || namespace.startsWith("__kvdb_");
    const cached = this.tableCache.get(namespace);
    if (cached) {
      if (isInternal && !cached.isInternal) {
        throw new KvdbConfigError(`Table "${namespace}" cannot be reopened as an internal table.`);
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

  /** Dynamically alter an existing schema table: add keys and/or indexes. */
  async alterTable(namespace: string, options: AlterTableOptions): Promise<void> {
    const tbl = this.table(namespace);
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
      if (table.cache && table.cache !== this.cache) {
        await table.cache.close().catch(() => {});
      }
      this.tableCache.delete(name);
    }
    if (this.cache) {
      await this.cache.deleteByPrefix(`schema:${this.tablePrefix}${effectiveName}:`).catch(() => {});
      await this.cache.delete(`_qce:${this.tablePrefix}${name}`).catch(() => {});
    }
    const driver = await this.getDriver();
    if (driver.dropSchemaTable) {
      await driver.dropSchemaTable(effectiveName);
      return true;
    }
    return false;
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

  async close(): Promise<void> {
    if (this.closePromise) {
      return this.closePromise;
    }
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

      // Close any table-level caches
      for (const table of this.tableCache.values()) {
        if (table.cache && table.cache !== this.cache) {
          await table.cache.close().catch(() => {});
        }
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
    const start = Date.now();
    try {
      const driver = await this.getDriver();
      await driver.has("__kvdb_health_probe__");
      return {
        ok: true,
        provider: driver.provider,
        latencyMs: Date.now() - start,
      };
    } catch (err) {
      const rawMessage = err instanceof Error ? err.message : String(err);
      const safeMessage = redactConnectionCredentials(rawMessage);
      return {
        ok: false,
        provider: this.factory.provider,
        latencyMs: Date.now() - start,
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

function createDriverFactory(options: KVDBOptions): DriverFactory {
  switch (options.driver) {
    case "sqlite":
      return new SqliteDriverFactory({
        url: options.url,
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
        poolOptions: options.pool,
      });
    case "mongodb":
      if (options.url === undefined) {
        throw new KvdbConfigError("The MongoDB driver requires a connection `url`.");
      }
      return new MongoDriverFactory({
        url: options.url,
        collection: options.table,
        indexes: options.indexes,
        clientOptions: options.pool,
      });
    case "redis":
      return new RedisDriverFactory({
        url: options.url,
        redisOptions: options.pool,
      });
    case "mysql":
      if (options.url === undefined) {
        throw new KvdbConfigError("The MySQL driver requires a connection `url`.");
      }
      return new MysqlDriverFactory({
        url: options.url,
        table: options.table,
        indexes: options.indexes,
        poolOptions: options.pool as any,
      });
    default: {
      const unknown: never = options.driver;
      throw new KvdbConfigError(`Unknown driver: ${JSON.stringify(unknown)}`);
    }
  }
}

function toCache(value: CacheOptions | Cache): Cache {
  return value instanceof Cache ? value : new Cache(value);
}

function resolveAutoIndex(
  option: boolean | { threshold: number } | undefined,
): AutoIndexManager | undefined {
  if (!option) return undefined;
  const threshold = option === true ? 25 : option.threshold;
  return new AutoIndexManager(threshold);
}

function redactConnectionCredentials(message: string): string {
  return message
    // URL userinfo: scheme://[user]:password@host (handles empty user and special chars in password)
    .replace(/([a-zA-Z][a-zA-Z0-9+.-]*:\/\/[^:\s/@]*:)[^\s@]*@/g, "$1***@")
    // Query parameters or key=value credentials (password=, pass=, token=, secret=, auth=)
    .replace(/([?&;\s](?:password|pass|pwd|token|secret|auth)=)[^\s&;]+/gi, "$1***");
}
