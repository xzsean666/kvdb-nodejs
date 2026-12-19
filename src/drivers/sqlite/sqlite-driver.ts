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
import { DatabaseSync, type StatementSync } from "node:sqlite";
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
  SQLITE_IDENTIFIER,
  clearSqliteStatementCache as clearStatementCache,
  closeStatement,
  configureSqliteDatabase,
  getCachedSqliteStatement as getCachedStatement,
  quoteSqliteIdent as quoteIdent,
  runSqliteTransaction as runTransaction,
} from "./sqlite-utils.js";
import {
  escapeSqlLike as escapeLike,
  formatSqlDefault,
  safeIndexName,
  schemaTableName,
} from "../shared/schema-helpers.js";
import { SqliteSchemaTable, sqliteType } from "./sqlite-schema-table.js";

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
      database = new DatabaseSync(file);
    } catch (cause) {
      throw new KvdbConnectionError(
        'Failed to initialize Node.js built-in "node:sqlite" database.',
        { cause },
      );
    }
    const driver = new SqliteDriver(database, file, this.options.table ?? "kvdb_kv");
    for (const path of this.options.indexes ?? []) driver.ensureIndex(path);
    return driver;
  }
}

class SqliteDriver implements Driver {
  readonly provider = PROVIDER;
  readonly capabilities = CAPABILITIES;

  private readonly dialect: SqliteDialect;
  private readonly statements: {
    get: StatementSync;
    upsert: StatementSync;
    delete: StatementSync;
    getByPrefix: StatementSync;
    deleteByPrefix: StatementSync;
  };
  private readonly queryStatements = new Map<string, StatementSync>();
  private readonly txContext = new AsyncLocalStorage<boolean>();
  private txChain: Promise<void> = Promise.resolve();
  private nestedTxChain: Promise<void> = Promise.resolve();
  private activeAsyncTx = false;
  private savepointSeq = 0;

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
      CREATE INDEX IF NOT EXISTS ${quoteIdent(`${table}_expires_at`)} ON ${quoteIdent(table)} ("expires_at");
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
    if (this.activeAsyncTx && !this.txContext.getStore()) {
      return this.txChain.then(() => {
        if (this.activeAsyncTx && !this.txContext.getStore()) {
          return this.withTxIsolation(fn);
        }
        return fn();
      });
    }
    return fn();
  }

  get(key: string): MaybePromise<RawEntry | undefined> {
    return this.withTxIsolation(() => {
      const row = this.statements.get.get(key) as
        | { value: string; expires_at: number | null }
        | undefined;
      if (row === undefined) return undefined;
      if (row.expires_at !== null && row.expires_at <= Date.now()) {
        this.statements.delete.run(key);
        return undefined;
      }
      return { value: row.value, expiresAt: row.expires_at ?? undefined };
    });
  }

  set(key: string, value: string, ttlMs?: number): MaybePromise<void> {
    return this.withTxIsolation(() => {
      const now = Date.now();
      this.statements.upsert.run({
        key,
        value,
        expiresAt: expiresAtFromTtl(ttlMs, now) ?? null,
        now,
      });
    });
  }

  delete(key: string): MaybePromise<boolean> {
    return this.withTxIsolation(() => Number(this.statements.delete.run(key).changes) > 0);
  }

  update(key: string, mutate: UpdateMutator): MaybePromise<void> {
    return this.withTxIsolation(() => {
      // BEGIN IMMEDIATE takes the write lock up front, so a concurrent updater on
      // another connection waits rather than reading a stale value (lost update).
      runTransaction(this.database, () => {
        const row = this.statements.get.get(key) as
          | { value: string; expires_at: number | null }
          | undefined;
        let current: RawEntry | undefined;
        const now = Date.now();
        if (row !== undefined) {
          if (row.expires_at !== null && row.expires_at <= now) {
            this.statements.delete.run(key);
          } else {
            current = { value: row.value, expiresAt: row.expires_at ?? undefined };
          }
        }
        const result = mutate(current);
        this.statements.upsert.run({
          key,
          value: result.value,
          expiresAt: expiresAtFromTtl(result.ttlMs, now) ?? null,
          now,
        });
      }, "IMMEDIATE");
    });
  }

  async transaction<T>(fn: () => Promise<T>): Promise<T> {
    if (this.txContext.getStore()) {
      const runNested = async (): Promise<T> => {
        const sp = `kvdb_async_sp_${++this.savepointSeq}`;
        this.database.exec(`SAVEPOINT ${sp}`);
        try {
          const res = await fn();
          this.database.exec(`RELEASE ${sp}`);
          return res;
        } catch (err) {
          try {
            if (this.database.isTransaction) {
              this.database.exec(`ROLLBACK TO ${sp}`);
              this.database.exec(`RELEASE ${sp}`);
            }
          } catch {
            // Transaction already aborted
          }
          throw err;
        }
      };
      const nextNested = this.nestedTxChain.then(runNested, runNested);
      this.nestedTxChain = nextNested.then(
        () => undefined,
        () => undefined,
      );
      return nextNested;
    }

    const execute = async (): Promise<T> => {
      this.activeAsyncTx = true;
      this.database.exec("BEGIN IMMEDIATE");
      try {
        const res = await this.txContext.run(true, fn);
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
      const row = this.statements.get.get(key) as
        | { value: string; expires_at: number | null }
        | undefined;
      if (row === undefined) return false;
      if (row.expires_at !== null && row.expires_at <= Date.now()) {
        this.statements.delete.run(key);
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
      const CHUNK_SIZE = 500;
      for (let i = 0; i < keys.length; i += CHUNK_SIZE) {
        const chunk = keys.slice(i, i + CHUNK_SIZE);
        const placeholders = chunk.map(() => "?").join(", ");
        const stmt = this.database.prepare(
          `SELECT "key", "value", "expires_at" FROM ${quoteIdent(this.table)} WHERE "key" IN (${placeholders})`,
        );
        try {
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
        } finally {
          closeStatement(stmt);
        }
      }
      if (expiredKeys.length > 0) {
        for (let i = 0; i < expiredKeys.length; i += CHUNK_SIZE) {
          const chunk = expiredKeys.slice(i, i + CHUNK_SIZE);
          const placeholders = chunk.map(() => "?").join(", ");
          const delStmt = this.database.prepare(
            `DELETE FROM ${quoteIdent(this.table)} WHERE "key" IN (${placeholders})`,
          );
          try {
            delStmt.run(...chunk);
          } finally {
            closeStatement(delStmt);
          }
        }
      }
      return keys.map((key) => byKey.get(key));
    });
  }

  setMany(entries: KVEntry[]): MaybePromise<void> {
    return this.withTxIsolation(() => {
      runTransaction(this.database, () => {
        const now = Date.now();
        for (const entry of entries) {
          this.statements.upsert.run({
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
        const CHUNK_SIZE = 500;
        for (let i = 0; i < keys.length; i += CHUNK_SIZE) {
          const chunk = keys.slice(i, i + CHUNK_SIZE);
          const placeholders = chunk.map(() => "?").join(", ");
          const stmt = this.database.prepare(
            `DELETE FROM ${quoteIdent(this.table)} WHERE "key" IN (${placeholders})`,
          );
          try {
            count += Number(stmt.run(...chunk).changes);
          } finally {
            closeStatement(stmt);
          }
        }
        return count;
      }, "IMMEDIATE");
    });
  }

  async *iterator(prefix?: string): AsyncGenerator<[string, RawEntry]> {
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

  getByPrefix(prefix: string): KVEntry[] {
    const rows = this.statements.getByPrefix.all(
      `${escapeLike(prefix)}%`,
      Date.now(),
    ) as { key: string; value: string }[];
    return rows.map((row) => ({ key: row.key, value: row.value }));
  }

  deleteByPrefix(prefix: string): number {
    return Number(this.statements.deleteByPrefix.run(`${escapeLike(prefix)}%`).changes);
  }

  private buildFindSql(
    where: QueryNode,
    options: FindOptions = {},
    keyPrefix?: string,
  ): { sql: string; params: unknown[]; selectPaths?: ReturnType<typeof parseSelectPaths> } {
    const compiled = compileWhere(where, this.dialect);
    const clauses = [`("expires_at" IS NULL OR "expires_at" > ?)`, `(${compiled.sql})`];
    const params: unknown[] = [Date.now(), ...compiled.params];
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

  find(where: QueryNode, options: FindOptions = {}, keyPrefix?: string): KVEntry[] {
    const { sql, params, selectPaths } = this.buildFindSql(where, options, keyPrefix);
    const stmt = getCachedStatement(this.queryStatements, this.database, sql);
    const rows = stmt.all(...(params as any[])) as { key: string; value?: string; _proj?: string }[];
    return rows.map((row) => ({
      key: row.key,
      value: selectPaths
        ? reconstructProjectedValueJson(row._proj, selectPaths)
        : (row.value as string),
    }));
  }

  async *findCursor(
    where: QueryNode,
    options: FindOptions = {},
    keyPrefix?: string,
  ): AsyncIterable<KVEntry> {
    const { sql, params, selectPaths } = this.buildFindSql(where, options, keyPrefix);
    const stmt = this.database.prepare(sql);
    const yieldEvery = options.yieldEvery && options.yieldEvery > 0 ? options.yieldEvery : 0;
    let count = 0;
    try {
      for (const row of stmt.iterate(...(params as any[])) as Iterable<{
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

  count(where: QueryNode, keyPrefix?: string): number {
    const compiled = compileWhere(where, this.dialect);
    const clauses = [`("expires_at" IS NULL OR "expires_at" > ?)`, `(${compiled.sql})`];
    const params: unknown[] = [Date.now(), ...compiled.params];
    if (keyPrefix) {
      clauses.push(`"key" LIKE ? ESCAPE '\\'`);
      params.push(`${escapeLike(keyPrefix)}%`);
    }

    const sql = `SELECT COUNT(*) AS c FROM ${quoteIdent(this.table)} WHERE ${clauses.join(" AND ")}`;
    const stmt = getCachedStatement(this.queryStatements, this.database, sql);
    const row = stmt.get(...(params as any[])) as { c: number };
    return row.c;
  }

  getExistingKeys(keys: string[]): MaybePromise<Set<string>> {
    return this.withTxIsolation(() => {
      const existing = new Set<string>();
      if (keys.length === 0) return existing;
      const now = Date.now();
      const CHUNK_SIZE = 500;
      for (let i = 0; i < keys.length; i += CHUNK_SIZE) {
        const chunk = keys.slice(i, i + CHUNK_SIZE);
        const placeholders = chunk.map(() => "?").join(", ");
        const stmt = this.database.prepare(
          `SELECT "key" FROM ${quoteIdent(this.table)} WHERE "key" IN (${placeholders}) AND ("expires_at" IS NULL OR "expires_at" > ?)`,
        );
        try {
          const rows = stmt.all(...chunk, now) as Array<{ key: string }>;
          for (const row of rows) existing.add(row.key);
        } finally {
          closeStatement(stmt);
        }
      }
      return existing;
    });
  }

  ensureIndex(jsonPath: string): void {
    clearStatementCache(this.queryStatements);
    const path = parsePath(jsonPath);
    const expression = this.dialect.scalarAt(path);
    const safe = jsonPath.replace(/[^A-Za-z0-9]/g, "_");
    const indexName = safeIndexName(`${this.table}_json_${safe}`);
    this.database.exec(
      `CREATE INDEX IF NOT EXISTS ${quoteIdent(indexName)} ON ${quoteIdent(this.table)} (${expression})`,
    );
  }


  openSchemaTable<Columns extends Record<string, unknown>>(
    name: string,
    schema?: TableSchema<Columns> | MultiKeySchema<Columns>,
  ): SchemaTableDriver<unknown, Columns> | undefined {
    this.database.exec(
      "CREATE TABLE IF NOT EXISTS kvdb_schema_registry (logical_name TEXT PRIMARY KEY, schema_json TEXT NOT NULL)",
    );
    const existing = this.database
      .prepare("SELECT schema_json FROM kvdb_schema_registry WHERE logical_name = ?")
      .get(name) as { schema_json: string } | undefined;
    if (existing && schema && !schemasEqual(JSON.parse(existing.schema_json) as TableSchema, schema)) {
      throw new KvdbConfigError(`Schema conflict for table ${name}`);
    }
    const resolved = (schema ?? (existing ? JSON.parse(existing.schema_json) : undefined)) as
      | TableSchema<Columns>
      | undefined;
    if (!resolved) return undefined;
    validateMultiKeySchema(resolved);
    const norm = normalizeTableSchema(resolved);
    const physical = schemaTableName(name);
    if (!existing) {
      const pkSql = `${quoteIdent(norm.primaryKey.name)} ${
        norm.primaryKey.type === "integer" ? "INTEGER PRIMARY KEY" : "TEXT PRIMARY KEY"
      }`;
      const definitions = Object.entries(norm.keys)
        .map(
          ([column, definition]) =>
            `${quoteIdent(column)} ${sqliteType(definition.type)}${
              definition.nullable === false ? " NOT NULL" : ""
            }${definition.default !== undefined ? ` DEFAULT ${sqlDefault(definition.default)}` : ""}`,
        )
        .join(",\n");
      const tsDefs = norm.timestamps !== false ? ', "created_at" INTEGER NOT NULL, "updated_at" INTEGER NOT NULL' : '';
      this.database.exec(
        `CREATE TABLE IF NOT EXISTS ${quoteIdent(physical)} (${pkSql}, ${definitions}${
          definitions ? "," : ""
        } "value" TEXT NOT NULL, "expires_at" INTEGER${tsDefs})`,
      );
      this.database.exec(
        `CREATE INDEX IF NOT EXISTS ${quoteIdent(`${physical}_expires_at`)} ON ${quoteIdent(
          physical,
        )} ("expires_at")`,
      );
      this.database
        .prepare("INSERT INTO kvdb_schema_registry (logical_name, schema_json) VALUES (?, ?)")
        .run(name, JSON.stringify(resolved));
      for (const [column, definition] of Object.entries(norm.keys)) {
        if (definition.index) {
          this.createColumnIndex(
            physical,
            column,
            typeof definition.index === "object" ? definition.index : {},
          );
        }
      }
      for (const index of norm.indexes) this.createCompositeIndex(physical, index);
    }
    const tbl = new SqliteSchemaTable(
      this.database,
      physical,
      name,
      resolved,
      <T>(fn: () => T) => this.withTxIsolation(fn),
    );
    this.schemaTables.add(tbl);
    return tbl;
  }

  private createColumnIndex(
    table: string,
    column: string,
    options: { name?: string; unique?: boolean },
  ): void {
    const index = options.name ?? `${table}_${column}_idx`;
    this.database.exec(
      `CREATE ${options.unique ? "UNIQUE " : ""}INDEX IF NOT EXISTS ${quoteIdent(
        index,
      )} ON ${quoteIdent(table)} (${quoteIdent(column)})`,
    );
  }

  private createCompositeIndex(
    table: string,
    definition: { name?: string; columns: string[]; unique?: boolean },
  ): void {
    const index = definition.name ?? `${table}_${definition.columns.join("_")}_idx`;
    this.database.exec(
      `CREATE ${definition.unique ? "UNIQUE " : ""}INDEX IF NOT EXISTS ${quoteIdent(
        index,
      )} ON ${quoteIdent(table)} (${definition.columns.map(quoteIdent).join(",")})`,
    );
  }

  purgeExpired(): number {
    let total = Number(
      this.database
        .prepare(`DELETE FROM ${quoteIdent(this.table)} WHERE "expires_at" IS NOT NULL AND "expires_at" <= ?`)
        .run(Date.now()).changes,
    );

    try {
      const reg = this.database
        .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name='kvdb_schema_registry'")
        .get();
      if (reg) {
        const rows = this.database.prepare("SELECT logical_name FROM kvdb_schema_registry").all() as {
          logical_name: string;
        }[];
        const now = Date.now();
        for (const r of rows) {
          const phys = schemaTableName(r.logical_name);
          try {
            total += Number(
              this.database
                .prepare(
                  `DELETE FROM ${quoteIdent(phys)} WHERE "expires_at" IS NOT NULL AND "expires_at" <= ?`,
                )
                .run(now).changes,
            );
          } catch {
            // Ignore dropped or missing schema table
          }
        }
      }
    } catch {
      // Ignore registry error
    }

    return total;
  }

  private readonly schemaTables = new Set<SqliteSchemaTable<any>>();

  raw(): DatabaseSync {
    return this.database;
  }

  dropSchemaTable(name: string): void {
    const physical = schemaTableName(name);
    for (const tbl of this.schemaTables) {
      if (tbl.logicalTableName === name || tbl.physicalTableName === physical) {
        tbl.dispose();
        this.schemaTables.delete(tbl);
      }
    }
    this.database.exec(`DROP TABLE IF EXISTS ${quoteIdent(physical)}`);
    try {
      this.database.prepare("DELETE FROM kvdb_schema_registry WHERE logical_name = ?").run(name);
    } catch {
      // Ignore if registry table does not exist
    }
  }

  async close(): Promise<void> {
    clearStatementCache(this.queryStatements);
    closeStatement(this.statements?.get);
    closeStatement(this.statements?.upsert);
    closeStatement(this.statements?.delete);
    closeStatement(this.statements?.getByPrefix);
    closeStatement(this.statements?.deleteByPrefix);
    (this as any).statements = undefined;
    for (const tbl of this.schemaTables) {
      tbl.dispose();
    }
    this.schemaTables.clear();
    this.database.close();
  }
}

function sqlDefault(value: unknown): string {
  return formatSqlDefault(value);
}
