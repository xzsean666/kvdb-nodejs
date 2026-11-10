// SQLite driver — Node.js native node:sqlite backend (docs/ARCHITECTURE.md §3, §5.2).
//
// Synchronous and in-process: the fastest way to use SQLite (no thread-pool
// hop). All keys arriving here are already physical (core/key.ts); this driver
// does no key rewriting. SQLite has no native TTL, so expiry is enforced here
// via an `expires_at` column filtered on every read.
//
// Powered by Node.js built-in `node:sqlite` (DatabaseSync), requiring ZERO
// external native dependencies or C++ compilation.

import { DatabaseSync, type StatementSync } from "node:sqlite";
import type {
  Driver,
  DriverFactory,
  DriverCapabilities,
  ProviderName,
  UpdateMutator,
  UpdateResult,
} from "../types.js";
import type { KVEntry, RawEntry } from "../../cache/types.js";
import type { QueryNode, FindOptions } from "../../query/ast.js";
import { compileWhere, compileOrderBy } from "../../query/compiler.js";
import { parsePath } from "../../query/parser.js";
import { SqliteDialect } from "./dialect.js";
import { expiresAtFromTtl } from "../../core/expiry.js";
import { KvdbConfigError, KvdbConnectionError } from "../../core/errors.js";
import {
  validateTableSchema,
  schemasEqual,
  evolveSchemaAddKey,
  evolveSchemaAddIndex,
  normalizeTableSchema,
} from "../../core/table-schema.js";
import type {
  TableSchema,
  MultiKeySchema,
  KeyDefinition,
  TableIndexDefinition,
  MultiKeyIndexDefinition,
  NormalizedSchema,
} from "../../core/table-schema.js";


import type { SchemaTableDriver } from "../types.js";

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

let savepointId = 0;

function runTransaction<T>(
  database: DatabaseSync,
  action: () => T,
  mode: "IMMEDIATE" | "DEFERRED" | "EXCLUSIVE" = "IMMEDIATE",
): T {
  if (database.isTransaction) {
    const sp = `kvdb_sp_${++savepointId}`;
    database.exec(`SAVEPOINT ${sp}`);
    try {
      const result = action();
      database.exec(`RELEASE ${sp}`);
      return result;
    } catch (err) {
      try {
        database.exec(`ROLLBACK TO ${sp}`);
      } catch {
        // Ignore rollback failure if transaction was auto-aborted
      }
      throw err;
    }
  }

  database.exec(`BEGIN ${mode}`);
  try {
    const result = action();
    database.exec("COMMIT");
    return result;
  } catch (err) {
    try {
      database.exec("ROLLBACK");
    } catch {
      // Ignore rollback failure if connection was closed or in invalid state
    }
    throw err;
  }
}

function closeStatement(stmt: unknown): void {
  try {
    (stmt as { close?: () => void })?.close?.();
  } catch {
    // Ignore close errors
  }
}

function getCachedStatement(
  cache: Map<string, StatementSync>,
  database: DatabaseSync,
  sql: string,
): StatementSync {
  let stmt = cache.get(sql);
  if (!stmt) {
    if (cache.size >= 128) {
      const oldest = cache.keys().next().value;
      if (oldest !== undefined) {
        closeStatement(cache.get(oldest));
        cache.delete(oldest);
      }
    }
    stmt = database.prepare(sql);
    cache.set(sql, stmt);
  }
  return stmt;
}

function clearStatementCache(cache: Map<string, StatementSync>): void {
  for (const stmt of cache.values()) {
    closeStatement(stmt);
  }
  cache.clear();
}

const IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/;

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

  constructor(
    private readonly database: DatabaseSync,
    file: string,
    private readonly table: string,
  ) {
    if (!IDENTIFIER.test(table)) {
      throw new KvdbConfigError(`Invalid SQLite table name: ${JSON.stringify(table)}`);
    }
    this.dialect = new SqliteDialect("value");

    this.database.exec("PRAGMA case_sensitive_like = ON;");
    this.database.exec("PRAGMA busy_timeout = 5000;");
    if (file !== ":memory:") {
      this.database.exec("PRAGMA journal_mode = WAL;");
      this.database.exec("PRAGMA synchronous = NORMAL;");
      this.database.exec("PRAGMA mmap_size = 268435456;");
      this.database.exec("PRAGMA cache_size = -64000;");
    }
    this.database.exec("PRAGMA temp_store = MEMORY;");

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

  get(key: string): RawEntry | undefined {
    const row = this.statements.get.get(key) as
      | { value: string; expires_at: number | null }
      | undefined;
    if (row === undefined) return undefined;
    if (row.expires_at !== null && row.expires_at <= Date.now()) {
      this.statements.delete.run(key);
      return undefined;
    }
    return { value: row.value, expiresAt: row.expires_at ?? undefined };
  }

  set(key: string, value: string, ttlMs?: number): void {
    const now = Date.now();
    this.statements.upsert.run({
      key,
      value,
      expiresAt: expiresAtFromTtl(ttlMs, now) ?? null,
      now,
    });
  }

  delete(key: string): boolean {
    return Number(this.statements.delete.run(key).changes) > 0;
  }

  update(key: string, mutate: UpdateMutator): void {
    // BEGIN IMMEDIATE takes the write lock up front, so a concurrent updater on
    // another connection waits rather than reading a stale value (lost update).
    runTransaction(this.database, () => {
      const result = mutate(this.get(key));
      const now = Date.now();
      this.statements.upsert.run({
        key,
        value: result.value,
        expiresAt: expiresAtFromTtl(result.ttlMs, now) ?? null,
        now,
      });
    }, "IMMEDIATE");
  }

  has(key: string): boolean {
    return this.get(key) !== undefined;
  }

  clear(): void {
    this.database.exec(`DELETE FROM ${quoteIdent(this.table)}`);
  }

  getMany(keys: string[]): (RawEntry | undefined)[] {
    return keys.map((key) => this.get(key));
  }

  setMany(entries: KVEntry[]): void {
    runTransaction(this.database, () => {
      for (const entry of entries) this.set(entry.key, entry.value, entry.ttlMs);
    }, "IMMEDIATE");
  }

  deleteMany(keys: string[]): number {
    return runTransaction(this.database, () => {
      let count = 0;
      for (const key of keys) if (this.delete(key)) count++;
      return count;
    }, "IMMEDIATE");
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
    for (const row of statement.iterate(...params) as Iterable<{
      key: string;
      value: string;
      expires_at: number | null;
    }>) {
      yield [row.key, { value: row.value, expiresAt: row.expires_at ?? undefined }];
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

  find(where: QueryNode, options: FindOptions = {}, keyPrefix?: string): KVEntry[] {
    const compiled = compileWhere(where, this.dialect);
    const clauses = [`("expires_at" IS NULL OR "expires_at" > ?)`, `(${compiled.sql})`];
    const params: unknown[] = [Date.now(), ...compiled.params];
    if (keyPrefix) {
      clauses.push(`"key" LIKE ? ESCAPE '\\'`);
      params.push(`${escapeLike(keyPrefix)}%`);
    }

    let sql = `SELECT "key", "value" FROM ${quoteIdent(this.table)} WHERE ${clauses.join(" AND ")}`;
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

    const stmt = getCachedStatement(this.queryStatements, this.database, sql);
    const rows = stmt.all(...(params as any[])) as { key: string; value: string }[];
    return rows.map((row) => ({ key: row.key, value: row.value }));
  }

  async *findCursor(
    where: QueryNode,
    options: FindOptions = {},
    keyPrefix?: string,
  ): AsyncIterable<KVEntry> {
    const compiled = compileWhere(where, this.dialect);
    const clauses = [`("expires_at" IS NULL OR "expires_at" > ?)`, `(${compiled.sql})`];
    const params: unknown[] = [Date.now(), ...compiled.params];
    if (keyPrefix) {
      clauses.push(`"key" LIKE ? ESCAPE '\\'`);
      params.push(`${escapeLike(keyPrefix)}%`);
    }

    let sql = `SELECT "key", "value" FROM ${quoteIdent(this.table)} WHERE ${clauses.join(" AND ")}`;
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

    const stmt = getCachedStatement(this.queryStatements, this.database, sql);
    for (const row of stmt.iterate(...(params as any[])) as Iterable<{ key: string; value: string }>) {
      yield { key: row.key, value: row.value };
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

  ensureIndex(jsonPath: string): void {
    clearStatementCache(this.queryStatements);
    const path = parsePath(jsonPath);
    const expression = this.dialect.scalarAt(path);
    const safe = jsonPath.replace(/[^A-Za-z0-9]/g, "_");
    const indexName = `${this.table}_json_${safe}`;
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
    validateTableSchema(resolved);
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
    const tbl = new SqliteSchemaTable(this.database, physical, name, resolved);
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
    this.database.exec(`DROP TABLE IF EXISTS "${physical}"`);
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

class SqliteSchemaTable<Columns extends Record<string, unknown>>
  implements SchemaTableDriver<unknown, Columns>
{
  schema: TableSchema<Columns>;
  private statements!: {
    get: StatementSync;
    delete: StatementSync;
    upsert: StatementSync;
    getBy: Map<string, StatementSync>;
  };
  private readonly queryStatements = new Map<string, StatementSync>();

  dispose(): void {
    clearStatementCache(this.queryStatements);
    if (this.statements?.getBy) {
      for (const stmt of this.statements.getBy.values()) {
        closeStatement(stmt);
      }
      this.statements.getBy.clear();
    }
    closeStatement(this.statements?.get);
    closeStatement(this.statements?.delete);
    closeStatement(this.statements?.upsert);
    (this as any).statements = undefined;
  }

  constructor(
    private readonly database: DatabaseSync,
    private readonly table: string,
    private readonly logicalName: string,
    schema: TableSchema<Columns>,
  ) {
    this.schema = schema;
    this.buildStatements();
  }

  private get pkName(): string {
    return this.schema.primaryKey?.name ?? "key";
  }

  private get secondaryKeys(): Record<string, KeyDefinition> {
    return (this.schema.keys ?? this.schema.columns ?? {}) as Record<string, KeyDefinition>;
  }

  private get hasTimestamps(): boolean {
    return this.schema.timestamps !== false;
  }

  private buildStatements(): void {
    const pk = this.pkName;
    const names = Object.keys(this.secondaryKeys);
    const fields = [pk, ...names, "value", "expires_at"];
    if (this.hasTimestamps) fields.push("created_at", "updated_at");
    const placeholders = fields.map((field) => `@${field}`).join(",");
    const updateClausesList = [...names, "value", "expires_at"];
    if (this.hasTimestamps) updateClausesList.push("updated_at");
    const updateClauses = updateClausesList
      .map((field) => `${quoteIdent(field)}=excluded.${quoteIdent(field)}`)
      .join(",");

    this.statements = {
      get: this.database.prepare(
        `SELECT * FROM ${quoteIdent(this.table)} WHERE ${quoteIdent(pk)} = ?`,
      ),
      delete: this.database.prepare(
        `DELETE FROM ${quoteIdent(this.table)} WHERE ${quoteIdent(pk)} = ?`,
      ),
      upsert: this.database.prepare(
        `INSERT INTO ${quoteIdent(this.table)} (${fields
          .map(quoteIdent)
          .join(",")}) VALUES (${placeholders}) ON CONFLICT(${quoteIdent(
          pk,
        )}) DO UPDATE SET ${updateClauses}`,
      ),
      getBy: new Map(),
    };
  }

  setRecord(
    key: string | number,
    value: string,
    columns: Record<string, unknown>,
    ttlMs?: number,
  ): void {
    const pk = this.pkName;
    const names = Object.keys(this.secondaryKeys);
    const now = Date.now();
    const params: Record<string, unknown> = {
      [pk]: key,
      value,
      expires_at: expiresAtFromTtl(ttlMs, now) ?? null,
    };
    if (this.hasTimestamps) {
      params.created_at = now;
      params.updated_at = now;
    }
    for (const name of names) {
      const def = this.secondaryKeys[name]!;
      const val =
        columns[name] !== undefined
          ? columns[name]
          : def.default !== undefined
          ? def.default
          : null;
      if (val === null || val === undefined) {
        params[name] = null;
      } else if (def.type === "boolean") {
        params[name] = val ? 1 : 0;
      } else if (def.type === "json") {
        params[name] = JSON.stringify(val);
      } else {
        params[name] = val;
      }
    }
    this.statements.upsert.run(params as any);
  }

  getRecord(
    key: string | number,
  ):
    | {
        key: string | number;
        value: string;
        columns: Record<string, unknown>;
        expiresAt?: number;
      }
    | undefined {
    const pk = this.pkName;
    const row = this.statements.get.get(key) as Record<string, unknown> | undefined;
    if (!row) return undefined;
    const expiry = row.expires_at as number | null;
    if (expiry !== null && expiry <= Date.now()) {
      this.delete(key);
      return undefined;
    }
    const columns: Record<string, unknown> = {};
    for (const [name, definition] of Object.entries(this.secondaryKeys)) {
      const raw = row[name];
      columns[name] =
        raw === null
          ? null
          : definition.type === "json" && typeof raw === "string"
          ? JSON.parse(raw)
          : definition.type === "boolean"
          ? Boolean(raw)
          : raw;
    }
    return {
      key: row[pk] as string | number,
      value: row.value as string,
      columns,
      expiresAt: expiry ?? undefined,
    };
  }

  getRecordByKey(
    keyName: string,
    keyValue: unknown,
  ):
    | {
        key: string | number;
        value: string;
        columns: Record<string, unknown>;
        expiresAt?: number;
      }
    | undefined {
    const pk = this.pkName;
    if (keyName === pk) {
      return this.getRecord(keyValue as string | number);
    }
    const def = this.secondaryKeys[keyName];
    if (!def) {
      throw new KvdbConfigError(`Unknown key: ${keyName}`);
    }
    const param =
      keyValue === null || keyValue === undefined
        ? null
        : def.type === "json"
        ? JSON.stringify(keyValue)
        : def.type === "boolean"
        ? keyValue
          ? 1
          : 0
        : keyValue;

    let stmt = this.statements.getBy.get(keyName);
    if (!stmt) {
      stmt = this.database.prepare(
        `SELECT * FROM ${quoteIdent(this.table)} WHERE ${quoteIdent(keyName)} = ?`,
      );
      this.statements.getBy.set(keyName, stmt);
    }

    const row = stmt.get(param as any) as Record<string, unknown> | undefined;
    if (!row) return undefined;
    const expiry = row.expires_at as number | null;
    if (expiry !== null && expiry <= Date.now()) {
      this.delete(row[pk] as string | number);
      return undefined;
    }
    const columns: Record<string, unknown> = {};
    for (const [name, definition] of Object.entries(this.secondaryKeys)) {
      const raw = row[name];
      columns[name] =
        raw === null
          ? null
          : definition.type === "json" && typeof raw === "string"
          ? JSON.parse(raw)
          : definition.type === "boolean"
          ? Boolean(raw)
          : raw;
    }
    return {
      key: row[pk] as string | number,
      value: row.value as string,
      columns,
      expiresAt: expiry ?? undefined,
    };
  }

  updateRecord(
    key: string | number,
    mutate: (
      current:
        | {
            key: string | number;
            value: string;
            columns: Record<string, unknown>;
            expiresAt?: number;
          }
        | undefined,
    ) => UpdateResult,
  ): void {
    runTransaction(this.database, () => {
      const current = this.getRecord(key);
      const result = mutate(current);
      const cols = result.columns !== undefined
        ? { ...(current ? current.columns : {}), ...result.columns }
        : (current ? current.columns : {});
      this.setRecord(key, result.value, cols, result.ttlMs);
    }, "IMMEDIATE");
  }

  delete(key: string | number): boolean {
    return Number(this.statements.delete.run(key).changes) > 0;
  }

  setRecords(
    items: Array<{
      key: string | number;
      value: string;
      columns: Record<string, unknown>;
      ttlMs?: number;
    }>,
  ): void {
    runTransaction(this.database, () => {
      for (const item of items) {
        this.setRecord(item.key, item.value, item.columns, item.ttlMs);
      }
    }, "IMMEDIATE");
  }

  deleteRecords(keys: (string | number)[]): number {
    return runTransaction(this.database, () => {
      let count = 0;
      for (const key of keys) {
        if (this.delete(key)) count++;
      }
      return count;
    }, "IMMEDIATE");
  }

  clear(): void {
    this.database.exec(`DELETE FROM ${quoteIdent(this.table)}`);
  }

  find(
    where: QueryNode,
    options: FindOptions = {},
  ): Array<{ key: string | number; value: string; columns: Record<string, unknown> }> {
    validateQueryColumns(where, this.schema);
    const dialect = new SqliteDialect("value");
    const compiled = compileWhere(where, dialect);
    const params: unknown[] = [Date.now(), ...compiled.params];
    let sql = `SELECT * FROM ${quoteIdent(
      this.table,
    )} WHERE ("expires_at" IS NULL OR "expires_at" > ?) AND (${compiled.sql})`;
    if (options.sort?.length) sql += ` ORDER BY ${compileOrderBy(options.sort, dialect)}`;
    if (options.limit !== undefined) {
      sql += " LIMIT ?";
      params.push(options.limit);
    }
    if (options.offset !== undefined) {
      sql += options.limit === undefined ? " LIMIT -1 OFFSET ?" : " OFFSET ?";
      params.push(options.offset);
    }

    const stmt = getCachedStatement(this.queryStatements, this.database, sql);
    const rows = stmt.all(...(params as any[])) as Record<string, unknown>[];
    const pk = this.pkName;
    return rows.map((row) => {
      const columns: Record<string, unknown> = {};
      for (const [name, definition] of Object.entries(this.secondaryKeys)) {
        const raw = row[name];
        columns[name] =
          raw === null
            ? null
            : definition.type === "json" && typeof raw === "string"
            ? JSON.parse(raw)
            : definition.type === "boolean"
            ? Boolean(raw)
            : raw;
      }
      return {
        key: row[pk] as string | number,
        value: row.value as string,
        columns,
      };
    });
  }

  async *findCursor(
    where: QueryNode,
    options: FindOptions = {},
  ): AsyncIterable<{ key: string | number; value: string; columns: Record<string, unknown> }> {
    validateQueryColumns(where, this.schema);
    const dialect = new SqliteDialect("value");
    const compiled = compileWhere(where, dialect);
    const params: unknown[] = [Date.now(), ...compiled.params];
    let sql = `SELECT * FROM ${quoteIdent(
      this.table,
    )} WHERE ("expires_at" IS NULL OR "expires_at" > ?) AND (${compiled.sql})`;
    if (options.sort?.length) sql += ` ORDER BY ${compileOrderBy(options.sort, dialect)}`;
    if (options.limit !== undefined) {
      sql += " LIMIT ?";
      params.push(options.limit);
    }
    if (options.offset !== undefined) {
      sql += options.limit === undefined ? " LIMIT -1 OFFSET ?" : " OFFSET ?";
      params.push(options.offset);
    }

    const stmt = getCachedStatement(this.queryStatements, this.database, sql);
    const pk = this.pkName;
    for (const row of stmt.iterate(...(params as any[])) as Iterable<Record<string, unknown>>) {
      const columns: Record<string, unknown> = {};
      for (const [name, definition] of Object.entries(this.secondaryKeys)) {
        const raw = row[name];
        columns[name] =
          raw === null
            ? null
            : definition.type === "json" && typeof raw === "string"
            ? JSON.parse(raw)
            : definition.type === "boolean"
            ? Boolean(raw)
            : raw;
      }
      yield {
        key: row[pk] as string | number,
        value: row.value as string,
        columns,
      };
    }
  }

  count(where: QueryNode): number {
    validateQueryColumns(where, this.schema);
    const dialect = new SqliteDialect("value");
    const compiled = compileWhere(where, dialect);
    const params: unknown[] = [Date.now(), ...compiled.params];
    const sql = `SELECT COUNT(*) AS c FROM ${quoteIdent(
      this.table,
    )} WHERE ("expires_at" IS NULL OR "expires_at" > ?) AND (${compiled.sql})`;

    const stmt = getCachedStatement(this.queryStatements, this.database, sql);
    const row = stmt.get(...(params as any[])) as { c: number };
    return row.c;
  }

  addKey(name: string, definition: KeyDefinition): void {
    const evolved = evolveSchemaAddKey(this.schema, name, definition);
    if (schemasEqual(this.schema, evolved)) return;

    clearStatementCache(this.queryStatements);
    const colSql = `${quoteIdent(name)} ${sqliteType(definition.type)}${
      definition.nullable === false ? " NOT NULL" : ""
    }${definition.default !== undefined ? ` DEFAULT ${sqlDefault(definition.default)}` : ""}`;
    this.database.exec(`ALTER TABLE ${quoteIdent(this.table)} ADD COLUMN ${colSql}`);

    if (definition.index) {
      const idxOpts = typeof definition.index === "object" ? definition.index : {};
      const idxName = idxOpts.name ?? `${this.table}_${name}_idx`;
      this.database.exec(
        `CREATE ${idxOpts.unique ? "UNIQUE " : ""}INDEX IF NOT EXISTS ${quoteIdent(
          idxName,
        )} ON ${quoteIdent(this.table)} (${quoteIdent(name)})`,
      );
    }

    this.schema = evolved as unknown as TableSchema<Columns>;
    this.database
      .prepare("UPDATE kvdb_schema_registry SET schema_json = ? WHERE logical_name = ?")
      .run(JSON.stringify(this.schema), this.logicalName);
    this.buildStatements();
  }

  addIndex(definition: TableIndexDefinition | MultiKeyIndexDefinition): void {
    const evolved = evolveSchemaAddIndex(this.schema, definition);
    if (schemasEqual(this.schema, evolved)) return;

    clearStatementCache(this.queryStatements);
    const cols = definition.keys ?? definition.columns ?? [];
    const idxName = definition.name ?? `${this.table}_${cols.join("_")}_idx`;
    this.database.exec(
      `CREATE ${definition.unique ? "UNIQUE " : ""}INDEX IF NOT EXISTS ${quoteIdent(
        idxName,
      )} ON ${quoteIdent(this.table)} (${cols.map(quoteIdent).join(",")})`,
    );

    this.schema = evolved as unknown as TableSchema<Columns>;
    this.database
      .prepare("UPDATE kvdb_schema_registry SET schema_json = ? WHERE logical_name = ?")
      .run(JSON.stringify(this.schema), this.logicalName);
  }

}

function validateQueryColumns(node: QueryNode, schema: TableSchema): void {
  const norm = normalizeTableSchema(schema);
  validateQueryColumnsInner(node, norm);
}

function validateQueryColumnsInner(node: QueryNode, schema: NormalizedSchema): void {
  if (node.kind === "cmp" || node.kind === "exists" || node.kind === "elemMatch") {
    if (node.path.sourceKind === "column") {
      const col = node.path.source;
      if (col !== schema.primaryKey.name && !(col in schema.keys)) {
        throw new KvdbConfigError(`Unknown schema column: ${col}`);
      }
    }
    if (node.kind === "elemMatch") validateQueryColumnsInner(node.child, schema);
    return;
  }
  if (node.kind === "and" || node.kind === "or" || node.kind === "nor") {
    for (const child of node.children) validateQueryColumnsInner(child, schema);
  }
  if (node.kind === "not") validateQueryColumnsInner(node.child, schema);
}


function schemaTableName(name: string): string {
  const safe = name.replace(/[^A-Za-z0-9_]/g, "_");
  return `kvdb_schema_${safe}_${simpleHash(name)}`;
}
function simpleHash(value: string): string { let hash = 0; for (const char of value) hash = (hash * 31 + char.charCodeAt(0)) >>> 0; return hash.toString(36); }
function sqliteType(type: string): string { return type === "number" ? "REAL" : type === "integer" || type === "boolean" ? "INTEGER" : "TEXT"; }
function sqlDefault(value: unknown): string {
  if (typeof value === "string") return `'${value.replace(/'/g, "''")}'`;
  if (typeof value === "boolean") return value ? "1" : "0";
  if (value === null) return "NULL";
  if (typeof value === "object") return `'${JSON.stringify(value).replace(/'/g, "''")}'`;
  return String(value);
}

/** Escape LIKE wildcards so a user prefix is matched literally (ESCAPE '\'). */
function escapeLike(prefix: string): string {
  return prefix.replace(/[\\%_]/g, (char) => `\\${char}`);
}

function quoteIdent(value: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(value)) {
    throw new KvdbConfigError(`Invalid SQL identifier: ${JSON.stringify(value)}`);
  }
  return `"${value}"`;
}
