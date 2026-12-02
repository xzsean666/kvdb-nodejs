// SQLite physical Multi-Key / SchemaTableDriver implementation (node:sqlite).

import type { DatabaseSync, StatementSync } from "node:sqlite";
import type { SchemaTableDriver, UpdateResult } from "../types.js";
import type { QueryNode, FindOptions } from "../../query/ast.js";
import { compileWhere, compileOrderBy } from "../../query/compiler.js";
import { parseSelectPaths, reconstructProjectedValueJson } from "../../query/projection.js";
import { SqliteDialect } from "./dialect.js";
import { expiresAtFromTtl } from "../../core/expiry.js";
import { KvdbConfigError } from "../../core/errors.js";
import { serialize, deserialize } from "../../core/serializer.js";
import {
  schemasEqual,
  evolveSchemaAddKey,
  evolveSchemaAddIndex,
} from "../../core/table-schema.js";
import type {
  TableSchema,
  KeyDefinition,
  TableIndexDefinition,
  MultiKeyIndexDefinition,
} from "../../core/table-schema.js";
import {
  clearSqliteStatementCache,
  closeStatement,
  getCachedSqliteStatement,
  quoteSqliteIdent as quoteIdent,
  runSqliteTransaction as runTransaction,
} from "./sqlite-utils.js";
import { formatSqlDefault, validateQueryColumns } from "../shared/schema-helpers.js";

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
  private statements!: {
    get: StatementSync;
    delete: StatementSync;
    upsert: StatementSync;
    getBy: Map<string, StatementSync>;
  };
  private readonly queryStatements = new Map<string, StatementSync>();

  constructor(
    private readonly database: DatabaseSync,
    private readonly table: string,
    private readonly logicalName: string,
    schema: TableSchema<Columns>,
  ) {
    this.schema = schema;
    this.buildStatements();
  }

  dispose(): void {
    clearSqliteStatementCache(this.queryStatements);
    this.closeOwnStatements();
    (this as any).statements = undefined;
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
        params[name] = serialize(val as any);
      } else {
        params[name] = val;
      }
    }
    this.statements.upsert.run(params as any);
  }

  getRecord(key: string | number): SchemaRowRecord | undefined {
    const row = this.statements.get.get(key) as Record<string, unknown> | undefined;
    if (!row) return undefined;
    const expiry = row.expires_at as number | null;
    if (expiry !== null && expiry <= Date.now()) {
      this.delete(key);
      return undefined;
    }
    return this.mapSchemaRow(row);
  }

  getRecords(keys: (string | number)[]): (SchemaRowRecord | undefined)[] {
    if (keys.length === 0) return [];
    const pk = this.pkName;
    const now = Date.now();
    const byKey = new Map<string | number, SchemaRowRecord>();
    const CHUNK_SIZE = 500;
    for (let i = 0; i < keys.length; i += CHUNK_SIZE) {
      const chunk = keys.slice(i, i + CHUNK_SIZE);
      const placeholders = chunk.map(() => "?").join(", ");
      const sql = `SELECT * FROM ${quoteIdent(this.table)} WHERE ${quoteIdent(pk)} IN (${placeholders})`;
      const stmt = getCachedSqliteStatement(this.queryStatements, this.database, sql);
      const rows = stmt.all(...(chunk as any[])) as Record<string, unknown>[];
      for (const row of rows) {
        const mapped = this.mapSchemaRow(row);
        if (mapped.expiresAt !== undefined && mapped.expiresAt <= now) {
          this.delete(mapped.key);
          continue;
        }
        byKey.set(mapped.key, mapped);
      }
    }
    return keys.map((k) => byKey.get(k));
  }

  getRecordByKey(keyName: string, keyValue: unknown): SchemaRowRecord | undefined {
    const pk = this.pkName;
    if (keyName === pk) {
      return this.getRecord(keyValue as string | number);
    }
    const def = Object.hasOwn(this.secondaryKeys, keyName) ? this.secondaryKeys[keyName] : undefined;
    if (!def) {
      throw new KvdbConfigError(`Unknown key: ${keyName}`);
    }
    const param =
      keyValue === null || keyValue === undefined
        ? null
        : def.type === "json"
          ? serialize(keyValue as any)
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
    return this.mapSchemaRow(row);
  }

  updateRecord(
    key: string | number,
    mutate: (current: SchemaRowRecord | undefined) => UpdateResult,
  ): void {
    runTransaction(this.database, () => {
      const current = this.getRecord(key);
      const result = mutate(current);
      const cols =
        result.columns !== undefined
          ? { ...(current ? current.columns : {}), ...result.columns }
          : current
            ? current.columns
            : {};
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

  private buildFindSql(
    where: QueryNode,
    options: FindOptions = {},
  ): { sql: string; params: unknown[]; selectPaths?: ReturnType<typeof parseSelectPaths> } {
    validateQueryColumns(where, this.schema);
    const dialect = new SqliteDialect("value", this.table);
    const compiled = compileWhere(where, dialect);
    const params: unknown[] = [Date.now(), ...compiled.params];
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
      columns[name] =
        raw === null
          ? null
          : definition.type === "json" && typeof raw === "string"
            ? deserialize(raw)
            : definition.type === "boolean"
              ? Boolean(raw)
              : raw;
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
  ): Array<{ key: string | number; value: string; columns: Record<string, unknown> }> {
    const { sql, params, selectPaths } = this.buildFindSql(where, options);
    const stmt = getCachedSqliteStatement(this.queryStatements, this.database, sql);
    const rows = stmt.all(...(params as any[])) as Record<string, unknown>[];
    return rows.map((row) => {
      const mapped = this.mapSchemaRow(row, selectPaths);
      return { key: mapped.key, value: mapped.value, columns: mapped.columns };
    });
  }

  async *findCursor(
    where: QueryNode,
    options: FindOptions = {},
  ): AsyncIterable<{ key: string | number; value: string; columns: Record<string, unknown> }> {
    const { sql, params, selectPaths } = this.buildFindSql(where, options);
    const stmt = this.database.prepare(sql);
    const yieldEvery = options.yieldEvery && options.yieldEvery > 0 ? options.yieldEvery : 0;
    let count = 0;
    try {
      for (const row of stmt.iterate(...(params as any[])) as Iterable<Record<string, unknown>>) {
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

  count(where: QueryNode): number {
    validateQueryColumns(where, this.schema);
    const dialect = new SqliteDialect("value", this.table);
    const compiled = compileWhere(where, dialect);
    const params: unknown[] = [Date.now(), ...compiled.params];
    const sql = `SELECT COUNT(*) AS c FROM ${quoteIdent(
      this.table,
    )} WHERE ("expires_at" IS NULL OR "expires_at" > ?) AND (${compiled.sql})`;

    const stmt = getCachedSqliteStatement(this.queryStatements, this.database, sql);
    const row = stmt.get(...(params as any[])) as { c: number };
    return row.c;
  }

  addKey(name: string, definition: KeyDefinition): void {
    const evolved = evolveSchemaAddKey(this.schema, name, definition);
    if (schemasEqual(this.schema, evolved)) return;

    clearSqliteStatementCache(this.queryStatements);
    const colSql = `${quoteIdent(name)} ${sqliteType(definition.type)}${
      definition.nullable === false ? " NOT NULL" : ""
    }${definition.default !== undefined ? ` DEFAULT ${formatSqlDefault(definition.default)}` : ""}`;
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
    this.closeOwnStatements();
    this.buildStatements();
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

  addIndex(definition: TableIndexDefinition | MultiKeyIndexDefinition): void {
    const evolved = evolveSchemaAddIndex(this.schema, definition);
    if (schemasEqual(this.schema, evolved)) return;

    clearSqliteStatementCache(this.queryStatements);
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

export function sqliteType(type: string): string {
  return type === "number" ? "REAL" : type === "integer" || type === "boolean" ? "INTEGER" : "TEXT";
}
