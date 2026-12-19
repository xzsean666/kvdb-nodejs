// SQLite physical Multi-Key / SchemaTableDriver implementation (node:sqlite).

import type { DatabaseSync, SQLInputValue, StatementSync } from "node:sqlite";
import type { SchemaTableDriver, UpdateResult } from "../types.js";
import type { MaybePromise } from "../../types/json.js";
import type { QueryNode, FindOptions } from "../../query/ast.js";
import { compileWhere, compileOrderBy } from "../../query/compiler.js";
import { parseSelectPaths, reconstructProjectedValueJson } from "../../query/projection.js";
import { SqliteDialect } from "./dialect.js";
import { expiresAtFromTtl } from "../../core/expiry.js";
import { KvdbConfigError, KvdbConnectionError } from "../../core/errors.js";
import { serialize, deserialize } from "../../core/serializer.js";
import {
  schemasEqual,
  evolveSchemaAddKey,
  evolveSchemaAddIndex,
} from "../../core/table-schema.js";
import type {
  TableSchema,
  NormalizedSchema,
  KeyDefinition,
  TableIndexDefinition,
  MultiKeyIndexDefinition,
} from "../../core/table-schema.js";
import {
  SQLITE_BATCH_CHUNK_SIZE,
  clearSqliteStatementCache,
  closeStatement,
  getCachedBatchStatement,
  getCachedSqliteStatement,
  quoteSqliteIdent as quoteIdent,
  runSqliteTransaction as runTransaction,
} from "./sqlite-utils.js";
import {
  applyMissingColumnDefault,
  formatSqlDefault,
  normalizeGroupCountKey,
  safeIndexName,
  validateQueryColumns,
} from "../shared/schema-helpers.js";

export type SchemaRowRecord = {
  key: string | number;
  value: string;
  columns: Record<string, unknown>;
  expiresAt?: number;
};

export class SqliteSchemaTable<Columns extends Record<string, unknown>>
  implements SchemaTableDriver<unknown, Columns>
{
  schema: TableSchema<Columns>;
  private statements?: {
    get: StatementSync;
    delete: StatementSync;
    upsert: StatementSync;
    getBy: Map<string, StatementSync>;
  };
  private readonly queryStatements = new Map<string, StatementSync>();
  private readonly fullBatchStatements = new Map<string, StatementSync>();
  private readonly batchStatements = new Map<string, StatementSync>();

  constructor(
    private readonly database: DatabaseSync,
    private readonly table: string,
    private readonly logicalName: string,
    schema: TableSchema<Columns>,
    private readonly withTxIsolation: <T>(fn: () => T) => MaybePromise<T> = (fn) => fn(),
    private readonly waitForTxIsolation: () => Promise<void> = async () => {},
  ) {
    this.schema = schema;
    this.buildStatements();
  }

  get physicalTableName(): string {
    return this.table;
  }

  get logicalTableName(): string {
    return this.logicalName;
  }

  dispose(): void {
    clearSqliteStatementCache(this.queryStatements);
    clearSqliteStatementCache(this.fullBatchStatements);
    clearSqliteStatementCache(this.batchStatements);
    this.closeOwnStatements();
    this.statements = undefined;
  }

  private requireStatements() {
    if (!this.statements) {
      throw new KvdbConnectionError(`SqliteSchemaTable "${this.logicalName}" is disposed`);
    }
    return this.statements;
  }

  private getBatchStatement(kind: "get" | "delete" | "exists", size: number): StatementSync {
    const key = `${kind}:${size}`;
    const pk = this.pkName;
    return getCachedBatchStatement(
      this.fullBatchStatements,
      this.batchStatements,
      this.database,
      key,
      size === SQLITE_BATCH_CHUNK_SIZE,
      () => {
        const placeholders = Array.from({ length: size }, () => "?").join(", ");
        if (kind === "get") {
          return `SELECT * FROM ${quoteIdent(this.table)} WHERE ${quoteIdent(pk)} IN (${placeholders})`;
        }
        if (kind === "delete") {
          return `DELETE FROM ${quoteIdent(this.table)} WHERE ${quoteIdent(pk)} IN (${placeholders})`;
        }
        return `SELECT ${quoteIdent(pk)} AS k FROM ${quoteIdent(this.table)} WHERE ${quoteIdent(pk)} IN (${placeholders}) AND ("expires_at" IS NULL OR "expires_at" > ?)`;
      },
    );
  }

  private get pkName(): string {
    return this.schema.primaryKey?.name ?? "key";
  }

  private get secondaryKeys(): Record<string, KeyDefinition> {
    return this.schema.keys;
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

  private buildRowParams(
    key: string | number,
    value: string,
    columns: Record<string, unknown>,
    ttlMs: number | undefined,
    now: number,
  ): Record<string, SQLInputValue> {
    const params: Record<string, SQLInputValue> = {
      [this.pkName]: key,
      value,
      expires_at: expiresAtFromTtl(ttlMs, now) ?? null,
    };
    if (this.hasTimestamps) {
      params.created_at = now;
      params.updated_at = now;
    }
    for (const [name, def] of Object.entries(this.secondaryKeys)) {
      const val = columns[name] !== undefined ? columns[name] : applyMissingColumnDefault(def);
      if (val === null || val === undefined) {
        params[name] = null;
      } else if (def.type === "boolean") {
        params[name] = val ? 1 : 0;
      } else if (def.type === "json") {
        params[name] = serialize(val);
      } else {
        params[name] = val as SQLInputValue;
      }
    }
    return params;
  }

  setRecord(
    key: string | number,
    value: string,
    columns: Record<string, unknown>,
    ttlMs?: number,
  ): MaybePromise<void> {
    return this.withTxIsolation(() => {
      const stmts = this.requireStatements();
      if (ttlMs !== undefined && (Number.isNaN(ttlMs) || ttlMs <= 0)) {
        stmts.delete.run(key);
        return;
      }
      const params = this.buildRowParams(key, value, columns, ttlMs, Date.now());
      stmts.upsert.run(params);
    });
  }

  getRecord(key: string | number): MaybePromise<SchemaRowRecord | undefined> {
    return this.withTxIsolation(() => {
      const stmts = this.requireStatements();
      const row = stmts.get.get(key) as Record<string, unknown> | undefined;
      if (!row) return undefined;
      const expiry = row.expires_at as number | null;
      if (expiry !== null && expiry <= Date.now()) {
        stmts.delete.run(key);
        return undefined;
      }
      return this.mapSchemaRow(row);
    });
  }

  getRecords(keys: (string | number)[]): MaybePromise<(SchemaRowRecord | undefined)[]> {
    return this.withTxIsolation(() => {
      if (keys.length === 0) return [];
      const now = Date.now();
      const byKey = new Map<string | number, SchemaRowRecord>();
      const expiredKeys: (string | number)[] = [];
      for (let i = 0; i < keys.length; i += SQLITE_BATCH_CHUNK_SIZE) {
        const chunk = keys.slice(i, i + SQLITE_BATCH_CHUNK_SIZE);
        const stmt = this.getBatchStatement("get", chunk.length);
        const rows = stmt.all(...chunk) as Record<string, unknown>[];
        for (const row of rows) {
          const mapped = this.mapSchemaRow(row);
          if (mapped.expiresAt !== undefined && mapped.expiresAt <= now) {
            expiredKeys.push(mapped.key);
            continue;
          }
          byKey.set(mapped.key, mapped);
        }
      }
      if (expiredKeys.length > 0) {
        for (let i = 0; i < expiredKeys.length; i += SQLITE_BATCH_CHUNK_SIZE) {
          const chunk = expiredKeys.slice(i, i + SQLITE_BATCH_CHUNK_SIZE);
          const delStmt = this.getBatchStatement("delete", chunk.length);
          delStmt.run(...chunk);
        }
      }
      return keys.map((k) => byKey.get(k));
    });
  }

  getRecordByKey(keyName: string, keyValue: unknown): MaybePromise<SchemaRowRecord | undefined> {
    return this.withTxIsolation(() => {
      const stmts = this.requireStatements();
      const pk = this.pkName;
      if (keyName === pk) {
        const row = stmts.get.get(keyValue as string | number) as
          | Record<string, unknown>
          | undefined;
        if (!row) return undefined;
        const expiry = row.expires_at as number | null;
        if (expiry !== null && expiry <= Date.now()) {
          stmts.delete.run(keyValue as string | number);
          return undefined;
        }
        return this.mapSchemaRow(row);
      }
      const def = Object.hasOwn(this.secondaryKeys, keyName) ? this.secondaryKeys[keyName] : undefined;
      if (!def) {
        throw new KvdbConfigError(`Unknown key: ${keyName}`);
      }
      const param: SQLInputValue =
        keyValue === null || keyValue === undefined
          ? null
          : def.type === "json"
            ? serialize(keyValue)
            : def.type === "boolean"
              ? keyValue
                ? 1
                : 0
              : (keyValue as SQLInputValue);

      let stmt = stmts.getBy.get(keyName);
      if (!stmt) {
        stmt = this.database.prepare(
          `SELECT * FROM ${quoteIdent(this.table)} WHERE ${quoteIdent(keyName)} = ? AND ("expires_at" IS NULL OR "expires_at" > ?) LIMIT 1`,
        );
        stmts.getBy.set(keyName, stmt);
      }

      const row = stmt.get(param, Date.now()) as Record<string, unknown> | undefined;
      if (!row) return undefined;
      return this.mapSchemaRow(row);
    });
  }

  updateRecord(
    key: string | number,
    mutate: (current: SchemaRowRecord | undefined) => UpdateResult,
  ): MaybePromise<void> {
    return this.withTxIsolation(() => {
      runTransaction(this.database, () => {
        const stmts = this.requireStatements();
        const row = stmts.get.get(key) as Record<string, unknown> | undefined;
        let current: SchemaRowRecord | undefined;
        const now = Date.now();
        if (row) {
          const expiry = row.expires_at as number | null;
          if (expiry !== null && expiry <= now) {
            stmts.delete.run(key);
          } else {
            current = this.mapSchemaRow(row);
          }
        }
        const result = mutate(current);
        if (result.ttlMs !== undefined && (Number.isNaN(result.ttlMs) || result.ttlMs <= 0)) {
          stmts.delete.run(key);
          return;
        }
        const cols =
          result.columns !== undefined
            ? { ...(current ? current.columns : {}), ...result.columns }
            : current
              ? current.columns
              : {};
        const params = this.buildRowParams(key, result.value, cols, result.ttlMs, now);
        stmts.upsert.run(params);
      }, "IMMEDIATE");
    });
  }

  delete(key: string | number): MaybePromise<boolean> {
    return this.withTxIsolation(() => Number(this.requireStatements().delete.run(key).changes) > 0);
  }

  setRecords(
    items: Array<{
      key: string | number;
      value: string;
      columns: Record<string, unknown>;
      ttlMs?: number;
    }>,
  ): MaybePromise<void> {
    return this.withTxIsolation(() => {
      runTransaction(this.database, () => {
        const stmts = this.requireStatements();
        const now = Date.now();
        for (const item of items) {
          if (item.ttlMs !== undefined && (Number.isNaN(item.ttlMs) || item.ttlMs <= 0)) {
            stmts.delete.run(item.key);
            continue;
          }
          const params = this.buildRowParams(item.key, item.value, item.columns, item.ttlMs, now);
          stmts.upsert.run(params);
        }
      }, "IMMEDIATE");
    });
  }

  getExistingKeys(keys: (string | number)[]): MaybePromise<Set<string | number>> {
    return this.withTxIsolation(() => {
      const existing = new Set<string | number>();
      if (keys.length === 0) return existing;
      const now = Date.now();
      for (let i = 0; i < keys.length; i += SQLITE_BATCH_CHUNK_SIZE) {
        const chunk = keys.slice(i, i + SQLITE_BATCH_CHUNK_SIZE);
        const stmt = this.getBatchStatement("exists", chunk.length);
        const rows = stmt.all(...chunk, now) as Array<{ k: string | number }>;
        for (const row of rows) existing.add(row.k);
      }
      return existing;
    });
  }

  deleteRecords(keys: (string | number)[]): MaybePromise<number> {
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

  clear(): MaybePromise<void> {
    return this.withTxIsolation(() => {
      this.database.exec(`DELETE FROM ${quoteIdent(this.table)}`);
    });
  }

  private buildFindSql(
    where: QueryNode,
    options: FindOptions = {},
  ): { sql: string; params: SQLInputValue[]; selectPaths?: ReturnType<typeof parseSelectPaths> } {
    validateQueryColumns(where, this.schema);
    const dialect = new SqliteDialect("value", this.table);
    const compiled = compileWhere(where, dialect);
    const params: SQLInputValue[] = [Date.now(), ...(compiled.params as SQLInputValue[])];
    const selectPaths = parseSelectPaths(options.select);
    let selectCols = "*";
    if (selectPaths) {
      const cols = [
        quoteIdent(this.pkName),
        ...Object.keys(this.secondaryKeys).map((c) => quoteIdent(c)),
        `"expires_at"`,
        `${dialect.selectValueExpr(selectPaths, "value")} AS "_proj"`,
      ];
      selectCols = cols.join(", ");
    }
    let sql = `SELECT ${selectCols} FROM ${quoteIdent(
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
    return { sql, params, selectPaths };
  }

  private mapSchemaRow(
    row: Record<string, unknown>,
    selectPaths?: ReturnType<typeof parseSelectPaths>,
  ): SchemaRowRecord {
    const pk = this.pkName;
    const columns: Record<string, unknown> = {};
    for (const [name, definition] of Object.entries(this.secondaryKeys)) {
      const raw = row[name];
      if (raw === null || raw === undefined) {
        columns[name] = raw === null ? null : applyMissingColumnDefault(definition);
      } else if (definition.type === "json" && typeof raw === "string") {
        columns[name] = deserialize(raw);
      } else if (definition.type === "boolean") {
        columns[name] = Boolean(raw);
      } else {
        columns[name] = raw;
      }
    }
    const expiry = row.expires_at as number | null | undefined;
    return {
      key: row[pk] as string | number,
      value: selectPaths
        ? reconstructProjectedValueJson(row._proj, selectPaths)
        : (row.value as string),
      columns,
      expiresAt: expiry ?? undefined,
    };
  }

  find(
    where: QueryNode,
    options: FindOptions = {},
  ): MaybePromise<Array<{ key: string | number; value: string; columns: Record<string, unknown> }>> {
    return this.withTxIsolation(() => {
      const { sql, params, selectPaths } = this.buildFindSql(where, options);
      const stmt = getCachedSqliteStatement(this.queryStatements, this.database, sql);
      const rows = stmt.all(...params) as Record<string, unknown>[];
      return rows.map((row) => {
        const mapped = this.mapSchemaRow(row, selectPaths);
        return { key: mapped.key, value: mapped.value, columns: mapped.columns };
      });
    });
  }

  async *findCursor(
    where: QueryNode,
    options: FindOptions = {},
  ): AsyncIterable<{ key: string | number; value: string; columns: Record<string, unknown> }> {
    await this.waitForTxIsolation();
    const { sql, params, selectPaths } = this.buildFindSql(where, options);
    const stmt = this.database.prepare(sql);
    const yieldEvery = options.yieldEvery && options.yieldEvery > 0 ? options.yieldEvery : 0;
    let count = 0;
    try {
      for (const row of stmt.iterate(...params) as Iterable<Record<string, unknown>>) {
        const mapped = this.mapSchemaRow(row, selectPaths);
        yield { key: mapped.key, value: mapped.value, columns: mapped.columns };
        count++;
        if (yieldEvery > 0 && count % yieldEvery === 0) {
          await new Promise<void>((resolve) => setImmediate(resolve));
        }
      }
    } finally {
      closeStatement(stmt);
    }
  }

  count(where: QueryNode): MaybePromise<number> {
    return this.withTxIsolation(() => {
      validateQueryColumns(where, this.schema);
      const dialect = new SqliteDialect("value", this.table);
      const compiled = compileWhere(where, dialect);
      const params: SQLInputValue[] = [Date.now(), ...(compiled.params as SQLInputValue[])];
      const sql = `SELECT COUNT(*) AS c FROM ${quoteIdent(
        this.table,
      )} WHERE ("expires_at" IS NULL OR "expires_at" > ?) AND (${compiled.sql})`;

      const stmt = getCachedSqliteStatement(this.queryStatements, this.database, sql);
      const row = stmt.get(...params) as { c: number };
      return row.c;
    });
  }

  countByColumn(columnName: string): MaybePromise<Record<string, number>> {
    return this.withTxIsolation(() => {
      if (columnName !== this.pkName && !Object.hasOwn(this.secondaryKeys, columnName)) {
        throw new KvdbConfigError(`Unknown key: ${columnName}`);
      }
      const colType =
        columnName === this.pkName
          ? (this.schema.primaryKey?.type ?? "string")
          : this.secondaryKeys[columnName]?.type;
      const colIdent = quoteIdent(columnName);
      const sql = `SELECT ${colIdent} AS k, COUNT(*) AS c FROM ${quoteIdent(
        this.table,
      )} WHERE ("expires_at" IS NULL OR "expires_at" > ?) GROUP BY ${colIdent}`;
      const stmt = getCachedSqliteStatement(this.queryStatements, this.database, sql);
      const rows = stmt.all(Date.now()) as Array<{ k: unknown; c: number }>;
      const counts: Record<string, number> = {};
      for (const row of rows) {
        if (row.k !== null && row.k !== undefined) {
          const key = normalizeGroupCountKey(row.k, colType);
          counts[key] = (counts[key] ?? 0) + Number(row.c);
        }
      }
      return counts;
    });
  }

  addKey(name: string, definition: KeyDefinition): MaybePromise<void> {
    return this.withTxIsolation(() => {
      const evolved = evolveSchemaAddKey(this.schema, name, definition);
      if (schemasEqual(this.schema, evolved)) return;

      const nextSchema = evolved as unknown as TableSchema<Columns>;
      runTransaction(
        this.database,
        () => {
          const colSql = `${quoteIdent(name)} ${sqliteType(definition.type)}${
            definition.nullable === false ? " NOT NULL" : ""
          }${definition.default !== undefined ? ` DEFAULT ${formatSqlDefault(definition.default, { isJsonColumn: definition.type === "json" })}` : ""}`;
          this.database.exec(`ALTER TABLE ${quoteIdent(this.table)} ADD COLUMN ${colSql}`);

          if (definition.index) {
            const idxOpts = typeof definition.index === "object" ? definition.index : {};
            const idxName = safeIndexName(idxOpts.name ?? `${this.table}_${name}_idx`);
            this.database.exec(
              `CREATE ${idxOpts.unique ? "UNIQUE " : ""}INDEX IF NOT EXISTS ${quoteIdent(
                idxName,
              )} ON ${quoteIdent(this.table)} (${quoteIdent(name)})`,
            );
          }

          const updateStmt = this.database.prepare(
            "UPDATE kvdb_schema_registry SET schema_json = ? WHERE logical_name = ?",
          );
          try {
            updateStmt.run(JSON.stringify(nextSchema), this.logicalName);
          } finally {
            closeStatement(updateStmt);
          }
        },
        "IMMEDIATE",
      );

      this.schema = nextSchema;
      clearSqliteStatementCache(this.queryStatements);
      clearSqliteStatementCache(this.fullBatchStatements);
      clearSqliteStatementCache(this.batchStatements);
      this.closeOwnStatements();
      this.buildStatements();
    });
  }

  private closeOwnStatements(): void {
    if (this.statements?.getBy) {
      for (const stmt of this.statements.getBy.values()) {
        closeStatement(stmt);
      }
      this.statements.getBy.clear();
    }
    closeStatement(this.statements?.get);
    closeStatement(this.statements?.delete);
    closeStatement(this.statements?.upsert);
  }

  addIndex(definition: TableIndexDefinition | MultiKeyIndexDefinition): MaybePromise<void> {
    return this.withTxIsolation(() => {
      const evolved = evolveSchemaAddIndex(this.schema, definition);
      if (schemasEqual(this.schema, evolved)) return;

      const nextSchema = evolved as unknown as TableSchema<Columns>;
      runTransaction(
        this.database,
        () => {
          const cols = definition.keys;
          const idxName = safeIndexName(definition.name ?? `${this.table}_${cols.join("_")}_idx`);
          this.database.exec(
            `CREATE ${definition.unique ? "UNIQUE " : ""}INDEX IF NOT EXISTS ${quoteIdent(
              idxName,
            )} ON ${quoteIdent(this.table)} (${cols.map(quoteIdent).join(",")})`,
          );

          const updateStmt = this.database.prepare(
            "UPDATE kvdb_schema_registry SET schema_json = ? WHERE logical_name = ?",
          );
          try {
            updateStmt.run(JSON.stringify(nextSchema), this.logicalName);
          } finally {
            closeStatement(updateStmt);
          }
        },
        "IMMEDIATE",
      );

      this.schema = nextSchema;
    });
  }
}

export function sqliteType(type: string): string {
  return type === "number" ? "REAL" : type === "integer" || type === "boolean" ? "INTEGER" : "TEXT";
}

function createColumnIndex(
  database: DatabaseSync,
  table: string,
  column: string,
  options: { name?: string; unique?: boolean },
): void {
  const index = safeIndexName(options.name ?? `${table}_${column}_idx`);
  database.exec(
    `CREATE ${options.unique ? "UNIQUE " : ""}INDEX IF NOT EXISTS ${quoteIdent(
      index,
    )} ON ${quoteIdent(table)} (${quoteIdent(column)})`,
  );
}

function createCompositeIndex(
  database: DatabaseSync,
  table: string,
  definition: { name?: string; keys: string[]; unique?: boolean },
): void {
  const index = safeIndexName(definition.name ?? `${table}_${definition.keys.join("_")}_idx`);
  database.exec(
    `CREATE ${definition.unique ? "UNIQUE " : ""}INDEX IF NOT EXISTS ${quoteIdent(
      index,
    )} ON ${quoteIdent(table)} (${definition.keys.map(quoteIdent).join(",")})`,
  );
}

/** Create the physical SQLite table, expires_at index, and declared single/composite indexes. */
export function createSqliteSchemaTableDdl(
  database: DatabaseSync,
  physical: string,
  norm: NormalizedSchema,
): void {
  const pkSql = `${quoteIdent(norm.primaryKey.name)} ${
    norm.primaryKey.type === "integer" ? "INTEGER PRIMARY KEY" : "TEXT PRIMARY KEY"
  }`;
  const definitions = Object.entries(norm.keys)
    .map(
      ([column, definition]) =>
        `${quoteIdent(column)} ${sqliteType(definition.type)}${
          definition.nullable === false ? " NOT NULL" : ""
        }${definition.default !== undefined ? ` DEFAULT ${formatSqlDefault(definition.default, { isJsonColumn: definition.type === "json" })}` : ""}`,
    )
    .join(",\n");
  const tsDefs =
    norm.timestamps !== false ? ', "created_at" INTEGER NOT NULL, "updated_at" INTEGER NOT NULL' : "";
  database.exec(
    `CREATE TABLE IF NOT EXISTS ${quoteIdent(physical)} (${pkSql}, ${definitions}${
      definitions ? "," : ""
    } "value" TEXT NOT NULL, "expires_at" INTEGER${tsDefs})`,
  );
  database.exec(
    `CREATE INDEX IF NOT EXISTS ${quoteIdent(
      safeIndexName(`${physical}_expires_at`),
    )} ON ${quoteIdent(physical)} ("expires_at")`,
  );
  for (const [column, definition] of Object.entries(norm.keys)) {
    if (definition.index) {
      createColumnIndex(
        database,
        physical,
        column,
        typeof definition.index === "object" ? definition.index : {},
      );
    }
  }
  for (const index of norm.indexes) createCompositeIndex(database, physical, index);
}
