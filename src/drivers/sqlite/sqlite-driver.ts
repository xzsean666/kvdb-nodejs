// SQLite driver — Node.js native node:sqlite backend (docs/ARCHITECTURE.md §3, §5.2).
//
// Synchronous and in-process: the fastest way to use SQLite (no thread-pool
// hop). All keys arriving here are already physical (core/key.ts); this driver
// does no key rewriting. SQLite has no native TTL, so expiry is enforced here
// via an `expires_at` column filtered on every read.
//
// Powered by Node.js built-in `node:sqlite` (DatabaseSync), requiring ZERO
// external native dependencies or C++ compilation.

import { AsyncLocalStorage } from "node:async_hooks";
import type { DatabaseSync, SQLInputValue, StatementSync } from "node:sqlite";
import type {
  Driver,
  DriverFactory,
  DriverCapabilities,
  ProviderName,
  UpdateMutator,
  SchemaTableDriver,
} from "../types.js";
import type { MaybePromise } from "../../types/json.js";
import type { KVEntry, RawEntry } from "../../cache/types.js";
import type { QueryNode, FindOptions } from "../../query/ast.js";
import { compileWhere, compileOrderBy } from "../../query/compiler.js";
import { parsePath } from "../../query/parser.js";
import { parseSelectPaths, reconstructProjectedValueJson } from "../../query/projection.js";
import { SqliteDialect } from "./dialect.js";
import { expiresAtFromTtl } from "../../core/expiry.js";
import { KvdbConfigError, KvdbConnectionError } from "../../core/errors.js";
import {
  validateMultiKeySchema,
  schemasEqual,
  normalizeTableSchema,
} from "../../core/table-schema.js";
import type {
  TableSchema,
  MultiKeySchema,
} from "../../core/table-schema.js";
import {
  SQLITE_BATCH_CHUNK_SIZE,
  SQLITE_IDENTIFIER,
  clearSqliteStatementCache as clearStatementCache,
  closeStatement,
  configureSqliteDatabase,
  getCachedBatchStatement,
  getCachedSqliteStatement as getCachedStatement,
  isSqliteMissingTableError,
  quoteSqliteIdent as quoteIdent,
  runSqliteTransaction as runTransaction,
  withSqliteStatement as withStatement,
} from "./sqlite-utils.js";
import {
  escapeSqlLike as escapeLike,
  safeIndexName,
  schemaTableName,
} from "../shared/schema-helpers.js";
import {
  SavepointQueue,
  purgeRegisteredSyncSqlTables,
  runWithAsyncSavepoint,
} from "../shared/sql-driver-utils.js";
import { SqliteSchemaTable, createSqliteSchemaTableDdl } from "./sqlite-schema-table.js";

const PROVIDER: ProviderName = "sqlite";

const CAPABILITIES: DriverCapabilities = {
  nativeTtl: false,
  jsonQuery: "sqlite-json",
  managesOwnPool: false,
  supportsTransactions: true,
  supportsPrefixScan: true,
};

export interface SqliteDriverOptions {
  /** File path, or ":memory:" for an in-memory database. Defaults to ":memory:". */
  url?: string;
  /** Physical table name. Defaults to "kvdb_kv". */
  table?: string;
  /**
   * JSON value paths to index when the table is created (e.g. ["profile.age"]).
   * Default: none — only the `key` primary key and the expires_at index exist.
   */
  indexes?: string[];
}

export class SqliteDriverFactory implements DriverFactory {
  readonly provider = PROVIDER;
  readonly capabilities = CAPABILITIES;

  constructor(private readonly options: SqliteDriverOptions = {}) {}

  async connect(): Promise<Driver> {
    const file = this.options.url ?? ":memory:";
    let database: DatabaseSync;
    try {
      const { DatabaseSync: DatabaseSyncCtor } = await import("node:sqlite");
      database = new DatabaseSyncCtor(file);
    } catch (cause) {
      throw new KvdbConnectionError(
        'Failed to initialize Node.js built-in "node:sqlite" database.',
        { cause },
      );
    }
    try {
      const driver = new SqliteDriver(database, file, this.options.table ?? "kvdb_kv");
      for (const path of this.options.indexes ?? []) driver.ensureIndex(path);
      return driver;
    } catch (err) {
      try {
        database.close();
      } catch {
        // Ignore secondary close error
      }
      throw err;
    }
  }
}

class SqliteDriver implements Driver {
  readonly provider = PROVIDER;
  readonly capabilities = CAPABILITIES;

  private readonly dialect: SqliteDialect;
  private statements?: {
    get: StatementSync;
    upsert: StatementSync;
    delete: StatementSync;
    getByPrefix: StatementSync;
    deleteByPrefix: StatementSync;
  };
  private readonly queryStatements = new Map<string, StatementSync>();
  private readonly fullBatchStatements = new Map<string, StatementSync>();
  private readonly batchStatements = new Map<string, StatementSync>();
  private readonly txContext = new AsyncLocalStorage<{ savepointQueue: SavepointQueue }>();
  private txChain: Promise<void> = Promise.resolve();
  private activeAsyncTx = false;
  private closing = false;

  constructor(
    private readonly database: DatabaseSync,
    file: string,
    private readonly table: string,
  ) {
    if (!SQLITE_IDENTIFIER.test(table)) {
      throw new KvdbConfigError(`Invalid SQLite table name: ${JSON.stringify(table)}`);
    }
    this.dialect = new SqliteDialect("value", table);

    configureSqliteDatabase(this.database, file);

    this.database.exec(`
      CREATE TABLE IF NOT EXISTS ${quoteIdent(table)} (
        "key"        TEXT PRIMARY KEY,
        "value"      TEXT NOT NULL,
        "expires_at" INTEGER,
        "created_at" INTEGER NOT NULL,
        "updated_at" INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS ${quoteIdent(safeIndexName(`${table}_expires_at`))} ON ${quoteIdent(table)} ("expires_at");
    `);

    this.statements = {
      get: this.database.prepare(`SELECT "value", "expires_at" FROM ${quoteIdent(table)} WHERE "key" = ?`),
      upsert: this.database.prepare(
        `INSERT INTO ${quoteIdent(table)} ("key", "value", "expires_at", "created_at", "updated_at")
         VALUES (@key, @value, @expiresAt, @now, @now)
         ON CONFLICT("key") DO UPDATE SET
           "value" = excluded."value",
           "expires_at" = excluded."expires_at",
           "updated_at" = excluded."updated_at"`,
      ),
      delete: this.database.prepare(`DELETE FROM ${quoteIdent(table)} WHERE "key" = ?`),
      getByPrefix: this.database.prepare(
        `SELECT "key", "value" FROM ${quoteIdent(table)}
         WHERE "key" LIKE ? ESCAPE '\\' AND ("expires_at" IS NULL OR "expires_at" > ?)`,
      ),
      deleteByPrefix: this.database.prepare(
        `DELETE FROM ${quoteIdent(table)} WHERE "key" LIKE ? ESCAPE '\\'`,
      ),
    };
  }

  private withTxIsolation<T>(fn: () => T): MaybePromise<T> {
    if (this.txContext.getStore()) {
      return fn();
    }
    if (this.closing) {
      throw new KvdbConnectionError("SQLite driver is closing or closed");
    }
    if (this.activeAsyncTx) {
      return this.txChain.then(() => {
        if (this.closing) {
          throw new KvdbConnectionError("SQLite driver is closing or closed");
        }
        if (this.activeAsyncTx) {
          return this.withTxIsolation(fn);
        }
        return fn();
      });
    }
    return fn();
  }

  private async waitForTxIsolation(): Promise<void> {
    if (this.txContext.getStore()) {
      return;
    }
    if (this.closing) {
      throw new KvdbConnectionError("SQLite driver is closing or closed");
    }
    while (this.activeAsyncTx) {
      await this.txChain;
      if (this.closing) {
        throw new KvdbConnectionError("SQLite driver is closing or closed");
      }
    }
  }

  private getBatchStatement(kind: "get" | "delete" | "exists", size: number): StatementSync {
    const key = `${kind}:${size}`;
    return getCachedBatchStatement(
      this.fullBatchStatements,
      this.batchStatements,
      this.database,
      key,
      size === SQLITE_BATCH_CHUNK_SIZE,
      () => {
        const placeholders = Array.from({ length: size }, () => "?").join(", ");
        if (kind === "get") {
          return `SELECT "key", "value", "expires_at" FROM ${quoteIdent(this.table)} WHERE "key" IN (${placeholders})`;
        }
        if (kind === "delete") {
          return `DELETE FROM ${quoteIdent(this.table)} WHERE "key" IN (${placeholders})`;
        }
        return `SELECT "key" FROM ${quoteIdent(this.table)} WHERE "key" IN (${placeholders}) AND ("expires_at" IS NULL OR "expires_at" > ?)`;
      },
    );
  }

  private requireStatements() {
    if (!this.statements) throw new KvdbConnectionError("SqliteDriver is closed");
    return this.statements;
  }

  get(key: string): MaybePromise<RawEntry | undefined> {
    return this.withTxIsolation(() => {
      const stmts = this.requireStatements();
      const row = stmts.get.get(key) as
        | { value: string; expires_at: number | null }
        | undefined;
      if (row === undefined) return undefined;
      if (row.expires_at !== null && row.expires_at <= Date.now()) {
        stmts.delete.run(key);
        return undefined;
      }
      return { value: row.value, expiresAt: row.expires_at ?? undefined };
    });
  }

  set(key: string, value: string, ttlMs?: number): MaybePromise<void> {
    return this.withTxIsolation(() => {
      const stmts = this.requireStatements();
      if (ttlMs !== undefined && (Number.isNaN(ttlMs) || ttlMs <= 0)) {
        stmts.delete.run(key);
        return;
      }
      const now = Date.now();
      stmts.upsert.run({
        key,
        value,
        expiresAt: expiresAtFromTtl(ttlMs, now) ?? null,
        now,
      });
    });
  }

  delete(key: string): MaybePromise<boolean> {
    return this.withTxIsolation(() => Number(this.requireStatements().delete.run(key).changes) > 0);
  }

  update(key: string, mutate: UpdateMutator): MaybePromise<void> {
    return this.withTxIsolation(() => {
      const stmts = this.requireStatements();
      // BEGIN IMMEDIATE takes the write lock up front, so a concurrent updater on
      // another connection waits rather than reading a stale value (lost update).
      runTransaction(this.database, () => {
        const row = stmts.get.get(key) as
          | { value: string; expires_at: number | null }
          | undefined;
        let current: RawEntry | undefined;
        const now = Date.now();
        if (row !== undefined) {
          if (row.expires_at !== null && row.expires_at <= now) {
            stmts.delete.run(key);
          } else {
            current = { value: row.value, expiresAt: row.expires_at ?? undefined };
          }
        }
        const result = mutate(current);
        if (result.ttlMs !== undefined && (Number.isNaN(result.ttlMs) || result.ttlMs <= 0)) {
          stmts.delete.run(key);
          return;
        }
        stmts.upsert.run({
          key,
          value: result.value,
          expiresAt: expiresAtFromTtl(result.ttlMs, now) ?? null,
          now,
        });
      }, "IMMEDIATE");
    });
  }

  async transaction<T>(fn: () => Promise<T>): Promise<T> {
    if (this.closing) {
      throw new KvdbConnectionError("SQLite driver is closing or closed");
    }
    const frame = this.txContext.getStore();
    if (frame) {
      return frame.savepointQueue.run(() =>
        runWithAsyncSavepoint(
          async (sql) => {
            if (sql.startsWith("SAVEPOINT ") || this.database.isTransaction) {
              this.database.exec(sql);
            }
          },
          "kvdb_async_sp",
          () => this.txContext.run({ savepointQueue: new SavepointQueue() }, fn),
        ),
      );
    }

    const execute = async (): Promise<T> => {
      if (this.closing) {
        throw new KvdbConnectionError("SQLite driver is closing or closed");
      }
      this.activeAsyncTx = true;
      this.database.exec("BEGIN IMMEDIATE");
      try {
        const res = await this.txContext.run({ savepointQueue: new SavepointQueue() }, fn);
        this.database.exec("COMMIT");
        return res;
      } catch (err) {
        try {
          if (this.database.isTransaction) {
            this.database.exec("ROLLBACK");
          }
        } catch {
          // Ignore secondary rollback error
        }
        throw err;
      } finally {
        this.activeAsyncTx = false;
      }
    };

    const next = this.txChain.then(execute, execute);
    this.txChain = next.then(
      () => undefined,
      () => undefined,
    );
    return next;
  }

  has(key: string): MaybePromise<boolean> {
    return this.withTxIsolation(() => {
      const stmts = this.requireStatements();
      const row = stmts.get.get(key) as
        | { value: string; expires_at: number | null }
        | undefined;
      if (row === undefined) return false;
      if (row.expires_at !== null && row.expires_at <= Date.now()) {
        stmts.delete.run(key);
        return false;
      }
      return true;
    });
  }

  clear(): MaybePromise<void> {
    return this.withTxIsolation(() => {
      this.database.exec(`DELETE FROM ${quoteIdent(this.table)}`);
    });
  }

  getMany(keys: string[]): MaybePromise<(RawEntry | undefined)[]> {
    return this.withTxIsolation(() => {
      if (keys.length === 0) return [];
      const now = Date.now();
      const byKey = new Map<string, RawEntry>();
      const expiredKeys: string[] = [];
      for (let i = 0; i < keys.length; i += SQLITE_BATCH_CHUNK_SIZE) {
        const chunk = keys.slice(i, i + SQLITE_BATCH_CHUNK_SIZE);
        const stmt = this.getBatchStatement("get", chunk.length);
        const rows = stmt.all(...chunk) as {
          key: string;
          value: string;
          expires_at: number | null;
        }[];
        for (const row of rows) {
          if (row.expires_at !== null && row.expires_at <= now) {
            expiredKeys.push(row.key);
            continue;
          }
          byKey.set(row.key, { value: row.value, expiresAt: row.expires_at ?? undefined });
        }
      }
      if (expiredKeys.length > 0) {
        for (let i = 0; i < expiredKeys.length; i += SQLITE_BATCH_CHUNK_SIZE) {
          const chunk = expiredKeys.slice(i, i + SQLITE_BATCH_CHUNK_SIZE);
          const delStmt = this.getBatchStatement("delete", chunk.length);
          delStmt.run(...chunk);
        }
      }
      return keys.map((key) => byKey.get(key));
    });
  }

  setMany(entries: KVEntry[]): MaybePromise<void> {
    return this.withTxIsolation(() => {
      runTransaction(this.database, () => {
        const stmts = this.requireStatements();
        const now = Date.now();
        for (const entry of entries) {
          if (entry.ttlMs !== undefined && (Number.isNaN(entry.ttlMs) || entry.ttlMs <= 0)) {
            stmts.delete.run(entry.key);
            continue;
          }
          stmts.upsert.run({
            key: entry.key,
            value: entry.value,
            expiresAt: expiresAtFromTtl(entry.ttlMs, now) ?? null,
            now,
          });
        }
      }, "IMMEDIATE");
    });
  }

  deleteMany(keys: string[]): MaybePromise<number> {
    return this.withTxIsolation(() => {
      if (keys.length === 0) return 0;
      return runTransaction(this.database, () => {
        let count = 0;
        for (let i = 0; i < keys.length; i += SQLITE_BATCH_CHUNK_SIZE) {
          const chunk = keys.slice(i, i + SQLITE_BATCH_CHUNK_SIZE);
          const stmt = this.getBatchStatement("delete", chunk.length);
          count += Number(stmt.run(...chunk).changes);
        }
        return count;
      }, "IMMEDIATE");
    });
  }

  async *iterator(prefix?: string): AsyncGenerator<[string, RawEntry]> {
    await this.waitForTxIsolation();
    const now = Date.now();
    const where =
      prefix === undefined
        ? '"expires_at" IS NULL OR "expires_at" > ?'
        : `"key" LIKE ? ESCAPE '\\' AND ("expires_at" IS NULL OR "expires_at" > ?)`;
    const params = prefix === undefined ? [now] : [`${escapeLike(prefix)}%`, now];
    const statement = this.database.prepare(
      `SELECT "key", "value", "expires_at" FROM ${quoteIdent(this.table)} WHERE ${where}`,
    );
    try {
      for (const row of statement.iterate(...params) as Iterable<{
        key: string;
        value: string;
        expires_at: number | null;
      }>) {
        yield [row.key, { value: row.value, expiresAt: row.expires_at ?? undefined }];
      }
    } finally {
      closeStatement(statement);
    }
  }

  getByPrefix(prefix: string): MaybePromise<KVEntry[]> {
    return this.withTxIsolation(() => {
      const rows = this.requireStatements().getByPrefix.all(
        `${escapeLike(prefix)}%`,
        Date.now(),
      ) as { key: string; value: string }[];
      return rows.map((row) => ({ key: row.key, value: row.value }));
    });
  }

  deleteByPrefix(prefix: string): MaybePromise<number> {
    return this.withTxIsolation(() =>
      Number(this.requireStatements().deleteByPrefix.run(`${escapeLike(prefix)}%`).changes),
    );
  }

  private buildFindSql(
    where: QueryNode,
    options: FindOptions = {},
    keyPrefix?: string,
  ): { sql: string; params: SQLInputValue[]; selectPaths?: ReturnType<typeof parseSelectPaths> } {
    const compiled = compileWhere(where, this.dialect);
    const clauses = [`("expires_at" IS NULL OR "expires_at" > ?)`, `(${compiled.sql})`];
    const params: SQLInputValue[] = [Date.now(), ...(compiled.params as SQLInputValue[])];
    if (keyPrefix) {
      clauses.push(`"key" LIKE ? ESCAPE '\\'`);
      params.push(`${escapeLike(keyPrefix)}%`);
    }

    const selectPaths = parseSelectPaths(options.select);
    const valueSelect = selectPaths
      ? `${this.dialect.selectValueExpr(selectPaths)} AS "_proj"`
      : `"value"`;
    let sql = `SELECT "key", ${valueSelect} FROM ${quoteIdent(this.table)} WHERE ${clauses.join(" AND ")}`;
    if (options.sort && options.sort.length > 0) {
      sql += ` ORDER BY ${compileOrderBy(options.sort, this.dialect)}`;
    }
    if (options.limit !== undefined) {
      sql += ` LIMIT ?`;
      params.push(options.limit);
    }
    if (options.offset !== undefined) {
      sql += options.limit === undefined ? ` LIMIT -1 OFFSET ?` : ` OFFSET ?`;
      params.push(options.offset);
    }
    return { sql, params, selectPaths };
  }

  find(where: QueryNode, options: FindOptions = {}, keyPrefix?: string): MaybePromise<KVEntry[]> {
    return this.withTxIsolation(() => {
      const { sql, params, selectPaths } = this.buildFindSql(where, options, keyPrefix);
      const stmt = getCachedStatement(this.queryStatements, this.database, sql);
      const rows = stmt.all(...params) as { key: string; value?: string; _proj?: string }[];
      return rows.map((row) => ({
        key: row.key,
        value: selectPaths
          ? reconstructProjectedValueJson(row._proj, selectPaths)
          : (row.value as string),
      }));
    });
  }

  async *findCursor(
    where: QueryNode,
    options: FindOptions = {},
    keyPrefix?: string,
  ): AsyncIterable<KVEntry> {
    await this.waitForTxIsolation();
    const { sql, params, selectPaths } = this.buildFindSql(where, options, keyPrefix);
    const stmt = this.database.prepare(sql);
    const yieldEvery = options.yieldEvery && options.yieldEvery > 0 ? options.yieldEvery : 0;
    let count = 0;
    try {
      for (const row of stmt.iterate(...params) as Iterable<{
        key: string;
        value?: string;
        _proj?: string;
      }>) {
        yield {
          key: row.key,
          value: selectPaths
            ? reconstructProjectedValueJson(row._proj, selectPaths)
            : (row.value as string),
        };
        count++;
        if (yieldEvery > 0 && count % yieldEvery === 0) {
          await new Promise<void>((resolve) => setImmediate(resolve));
        }
      }
    } finally {
      closeStatement(stmt);
    }
  }

  count(where: QueryNode, keyPrefix?: string): MaybePromise<number> {
    return this.withTxIsolation(() => {
      const compiled = compileWhere(where, this.dialect);
      const clauses = [`("expires_at" IS NULL OR "expires_at" > ?)`, `(${compiled.sql})`];
      const params: SQLInputValue[] = [Date.now(), ...(compiled.params as SQLInputValue[])];
      if (keyPrefix) {
        clauses.push(`"key" LIKE ? ESCAPE '\\'`);
        params.push(`${escapeLike(keyPrefix)}%`);
      }

      const sql = `SELECT COUNT(*) AS c FROM ${quoteIdent(this.table)} WHERE ${clauses.join(" AND ")}`;
      const stmt = getCachedStatement(this.queryStatements, this.database, sql);
      const row = stmt.get(...params) as { c: number };
      return row.c;
    });
  }

  getExistingKeys(keys: string[]): MaybePromise<Set<string>> {
    return this.withTxIsolation(() => {
      const existing = new Set<string>();
      if (keys.length === 0) return existing;
      const now = Date.now();
      for (let i = 0; i < keys.length; i += SQLITE_BATCH_CHUNK_SIZE) {
        const chunk = keys.slice(i, i + SQLITE_BATCH_CHUNK_SIZE);
        const stmt = this.getBatchStatement("exists", chunk.length);
        const rows = stmt.all(...chunk, now) as Array<{ key: string }>;
        for (const row of rows) existing.add(row.key);
      }
      return existing;
    });
  }

  ensureIndex(jsonPath: string): MaybePromise<void> {
    return this.withTxIsolation(() => {
      clearStatementCache(this.queryStatements);
      const path = parsePath(jsonPath);
      const expression = this.dialect.scalarAt(path);
      const safe = jsonPath.replace(/[^A-Za-z0-9]/g, "_");
      const indexName = safeIndexName(`${this.table}_json_${safe}`);
      this.database.exec(
        `CREATE INDEX IF NOT EXISTS ${quoteIdent(indexName)} ON ${quoteIdent(this.table)} (${expression})`,
      );
    });
  }


  openSchemaTable<Columns extends Record<string, unknown>>(
    name: string,
    schema?: TableSchema<Columns> | MultiKeySchema<Columns>,
  ): MaybePromise<SchemaTableDriver<unknown, Columns> | undefined> {
    return this.withTxIsolation(() => {
      const physical = schemaTableName(name);
      const resolved = runTransaction(
        this.database,
        () => {
          this.database.exec(
            "CREATE TABLE IF NOT EXISTS kvdb_schema_registry (logical_name TEXT PRIMARY KEY, schema_json TEXT NOT NULL)",
          );
          const existing = withStatement(
            this.database,
            "SELECT schema_json FROM kvdb_schema_registry WHERE logical_name = ?",
            (stmt) => stmt.get(name) as { schema_json: string } | undefined,
          );

          if (existing && schema && !schemasEqual(JSON.parse(existing.schema_json) as TableSchema, schema)) {
            throw new KvdbConfigError(`Schema conflict for table ${name}`);
          }
          const resolvedSchema = (schema ?? (existing ? JSON.parse(existing.schema_json) : undefined)) as
            | TableSchema<Columns>
            | undefined;
          if (!resolvedSchema) return undefined;
          validateMultiKeySchema(resolvedSchema);
          const norm = normalizeTableSchema(resolvedSchema);
          if (!existing) {
            createSqliteSchemaTableDdl(this.database, physical, norm);
            withStatement(
              this.database,
              "INSERT INTO kvdb_schema_registry (logical_name, schema_json) VALUES (?, ?)",
              (stmt) => stmt.run(name, JSON.stringify(resolvedSchema)),
            );
          }
          return resolvedSchema;
        },
        "IMMEDIATE",
      );

      if (!resolved) return undefined;
      for (const existingTbl of this.schemaTables) {
        if (existingTbl.logicalTableName === name && existingTbl.physicalTableName === physical) {
          return existingTbl as unknown as SchemaTableDriver<unknown, Columns>;
        }
      }
      const tbl = new SqliteSchemaTable(
        this.database,
        physical,
        name,
        resolved,
        <T>(fn: () => T) => this.withTxIsolation(fn),
        () => this.waitForTxIsolation(),
      );
      this.schemaTables.add(tbl);
      return tbl;
    });
  }

  purgeExpired(): MaybePromise<number> {
    return this.withTxIsolation(() =>
      purgeRegisteredSyncSqlTables({
        mainTable: this.table,
        deleteFromTable: (tableName, now) =>
          withStatement(
            this.database,
            `DELETE FROM ${quoteIdent(tableName)} WHERE "expires_at" IS NOT NULL AND "expires_at" <= ?`,
            (stmt) => Number(stmt.run(now).changes),
          ),
        hasRegistry: () =>
          withStatement(
            this.database,
            "SELECT name FROM sqlite_master WHERE type='table' AND name='kvdb_schema_registry'",
            (stmt) => Boolean(stmt.get()),
          ),
        listRegisteredTables: () =>
          withStatement(
            this.database,
            "SELECT logical_name FROM kvdb_schema_registry",
            (stmt) => (stmt.all() as { logical_name: string }[]).map((r) => r.logical_name),
          ),
        resolvePhysicalName: (logicalName) => schemaTableName(logicalName),
        isMissingTable: isSqliteMissingTableError,
      }),
    );
  }

  private readonly schemaTables = new Set<{
    readonly logicalTableName: string;
    readonly physicalTableName: string;
    dispose(): void;
  }>();

  raw(): DatabaseSync {
    return this.database;
  }

  dropSchemaTable(name: string): MaybePromise<boolean> {
    return this.withTxIsolation(() => {
      const physical = schemaTableName(name);
      for (const tbl of this.schemaTables) {
        if (tbl.logicalTableName === name || tbl.physicalTableName === physical) {
          tbl.dispose();
          this.schemaTables.delete(tbl);
        }
      }
      const tableExisted = withStatement(
        this.database,
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (stmt) => Boolean(stmt.get(physical)),
      );
      this.database.exec(`DROP TABLE IF EXISTS ${quoteIdent(physical)}`);
      let registryDeleted = false;
      try {
        registryDeleted = withStatement(
          this.database,
          "DELETE FROM kvdb_schema_registry WHERE logical_name = ?",
          (stmt) => Number(stmt.run(name).changes) > 0,
        );
      } catch (err) {
        if (!isSqliteMissingTableError(err)) throw err;
      }
      return tableExisted || registryDeleted;
    });
  }

  async close(): Promise<void> {
    if (this.closing) {
      await this.txChain.catch(() => {});
      return;
    }
    this.closing = true;
    await this.txChain.catch(() => {});
    clearStatementCache(this.queryStatements);
    clearStatementCache(this.fullBatchStatements);
    clearStatementCache(this.batchStatements);
    closeStatement(this.statements?.get);
    closeStatement(this.statements?.upsert);
    closeStatement(this.statements?.delete);
    closeStatement(this.statements?.getByPrefix);
    closeStatement(this.statements?.deleteByPrefix);
    this.statements = undefined;
    for (const tbl of this.schemaTables) {
      tbl.dispose();
    }
    this.schemaTables.clear();
    this.database.close();
  }
}
