// MySQL / MariaDB physical Multi-Key / SchemaTableDriver implementation.

import { AsyncLocalStorage } from "node:async_hooks";
import type { Pool, PoolConnection, RowDataPacket, ResultSetHeader } from "mysql2/promise";
import type { SchemaTableDriver, UpdateResult } from "../types.js";
import type { QueryNode, FindOptions } from "../../query/ast.js";
import { compileWhere, compileOrderBy } from "../../query/compiler.js";
import { parseSelectPaths, reconstructProjectedValueJson } from "../../query/projection.js";
import { MysqlDialect } from "./dialect.js";
import { KvdbConfigError, KvdbConnectionError } from "../../core/errors.js";
import type {
  TableSchema,
  KeyDefinition,
  TableIndexDefinition,
  MultiKeyIndexDefinition,
} from "../../core/table-schema.js";
import {
  schemasEqual,
  evolveSchemaAddKey,
  evolveSchemaAddIndex,
} from "../../core/table-schema.js";
import { expiresAtFromTtl, isImmediateExpiryTtl } from "../../core/expiry.js";
import { compareKeysDeterministic } from "../../core/batcher.js";
import { serialize, deserialize } from "../../core/serializer.js";
import {
  SQL_IDENTIFIER as IDENTIFIER,
  applyMissingColumnDefault,
  formatSqlDefault,
  normalizeGroupCountKey,
  safeIndexName as sharedSafeIndexName,
  validateQueryColumns,
} from "../shared/schema-helpers.js";
import { streamSqlCursor } from "../shared/sql-cursor.js";
import { SavepointQueue, runWithAsyncSavepoint } from "../shared/sql-driver-utils.js";

export interface MysqlTxFrame {
  conn: PoolConnection;
  savepointQueue: SavepointQueue;
}

type MysqlErrorLike = { code?: string; errno?: number; message?: string };

export type MysqlSchemaRowRecord = {
  key: string | number;
  value: string;
  columns: Record<string, unknown>;
  expiresAt?: number;
};

export function mysqlType(type: string): string {
  switch (type) {
    case "integer":
      return "BIGINT";
    case "number":
      return "DOUBLE";
    case "boolean":
      return "TINYINT(1)";
    case "json":
      return "LONGTEXT";
    default:
      return "VARCHAR(255)";
  }
}

export function mysqlDefault(value: unknown, isJsonColumn?: boolean): string {
  return formatSqlDefault(value, { escapeBackslash: true, isJsonColumn });
}

export function buildMysqlUpsertUpdate(
  columns: readonly string[],
  useRowAlias: boolean,
): { aliasClause: string; updateClause: string } {
  if (useRowAlias) {
    return {
      aliasClause: "AS `new_row`",
      updateClause: columns.map((c) => `\`${c}\` = \`new_row\`.\`${c}\``).join(", "),
    };
  }
  return {
    aliasClause: "",
    updateClause: columns.map((c) => `\`${c}\` = VALUES(\`${c}\`)`).join(", "),
  };
}

export class MysqlSchemaTable<Columns extends Record<string, unknown>>
  implements SchemaTableDriver<unknown, Columns>
{
  schema: TableSchema<Columns>;

  constructor(
    private readonly pool: Pool,
    private readonly table: string,
    private readonly logicalName: string,
    schema: TableSchema<Columns>,
    private readonly useRowAlias: boolean = false,
    private readonly txContext?: AsyncLocalStorage<MysqlTxFrame>,
  ) {
    this.schema = schema;
  }

  private get queryable(): Pick<Pool, "query"> {
    return this.txContext?.getStore()?.conn ?? this.pool;
  }

  private buildDialect(): MysqlDialect {
    const columnTypes = new Map<string, string>();
    columnTypes.set(this.pkName, this.schema.primaryKey?.type ?? "string");
    for (const [name, def] of Object.entries(this.secondaryKeys)) {
      columnTypes.set(name, def.type);
    }
    return new MysqlDialect("value", columnTypes);
  }

  private async runWithTxConn<T>(fn: (conn: PoolConnection) => Promise<T>): Promise<T> {
    const existing = this.txContext?.getStore();
    if (existing) {
      return existing.savepointQueue.run(() =>
        runWithAsyncSavepoint((sql) => existing.conn.query(sql), "kvdb_ssp", () =>
          fn(existing.conn),
        ),
      );
    }
    const conn = await this.pool.getConnection();
    try {
      await conn.beginTransaction();
      const res = await fn(conn);
      await conn.commit();
      return res;
    } catch (err) {
      await conn.rollback().catch(() => {});
      throw err;
    } finally {
      conn.release();
    }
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

  async setRecord(
    key: string | number,
    value: string,
    columns: Record<string, unknown>,
    ttlMs?: number,
  ): Promise<void> {
    if (ttlMs !== undefined && (Number.isNaN(ttlMs) || ttlMs <= 0)) {
      await this.delete(key);
      return;
    }
    const pk = this.pkName;
    const now = Date.now();
    const cols = Object.keys(this.secondaryKeys);
    const colNames = [pk, ...cols, "value", "expires_at"];
    if (this.hasTimestamps) colNames.push("created_at", "updated_at");
    const placeholders = colNames.map(() => "?").join(", ");

    const values = [
      key,
      ...cols.map((name) => this.serializeColumnValue(name, columns[name])),
      value,
      expiresAtFromTtl(ttlMs, now) ?? null,
    ];
    if (this.hasTimestamps) {
      values.push(now, now);
    }

    const updateCols = [...cols, "value", "expires_at"];
    if (this.hasTimestamps) updateCols.push("updated_at");
    const { aliasClause, updateClause } = buildMysqlUpsertUpdate(updateCols, this.useRowAlias);

    await this.queryable.query(
      `INSERT INTO \`${this.table}\` (${colNames.map((c) => `\`${c}\``).join(", ")})
       VALUES (${placeholders}) ${aliasClause}
       ON DUPLICATE KEY UPDATE ${updateClause}`,
      values,
    );
  }

  async setRecords(
    items: Array<{
      key: string | number;
      value: string;
      columns: Record<string, unknown>;
      ttlMs?: number;
    }>,
  ): Promise<void> {
    if (items.length === 0) return;
    // Deduplicate by primary key (last write wins) BEFORE splitting into expired vs live
    const deduped = new Map<string | number, typeof items[number]>();
    for (const item of items) {
      deduped.set(item.key, item);
    }
    const expiredKeys: (string | number)[] = [];
    const liveItems: typeof items = [];
    for (const item of deduped.values()) {
      if (item.ttlMs !== undefined && (Number.isNaN(item.ttlMs) || item.ttlMs <= 0)) {
        expiredKeys.push(item.key);
      } else {
        liveItems.push(item);
      }
    }
    const sortedItems =
      liveItems.length > 1
        ? liveItems.sort((a, b) => compareKeysDeterministic(a.key, b.key))
        : liveItems;
    await this.runWithTxConn(async (conn) => {
      const pk = this.pkName;
      if (expiredKeys.length > 0) {
        const DELETE_CHUNK = 500;
        for (let i = 0; i < expiredKeys.length; i += DELETE_CHUNK) {
          const chunk = expiredKeys.slice(i, i + DELETE_CHUNK);
          await conn.query(`DELETE FROM \`${this.table}\` WHERE \`${pk}\` IN (?)`, [chunk]);
        }
      }
      if (sortedItems.length === 0) return;
      const now = Date.now();
      const cols = Object.keys(this.secondaryKeys);
      const colNames = [pk, ...cols, "value", "expires_at"];
      if (this.hasTimestamps) colNames.push("created_at", "updated_at");
      const tuplePlaceholders = `(${colNames.map(() => "?").join(", ")})`;
      const updateCols = [...cols, "value", "expires_at"];
      if (this.hasTimestamps) updateCols.push("updated_at");
      const { aliasClause, updateClause } = buildMysqlUpsertUpdate(updateCols, this.useRowAlias);

      const CHUNK_SIZE = Math.max(1, Math.min(200, Math.floor(60_000 / colNames.length)));
      for (let i = 0; i < sortedItems.length; i += CHUNK_SIZE) {
        const chunk = sortedItems.slice(i, i + CHUNK_SIZE);
        const allParams: unknown[] = [];
        const tuples: string[] = [];

        for (const item of chunk) {
          tuples.push(tuplePlaceholders);
          allParams.push(
            item.key,
            ...cols.map((name) => this.serializeColumnValue(name, item.columns[name])),
            item.value,
            expiresAtFromTtl(item.ttlMs, now) ?? null,
          );
          if (this.hasTimestamps) {
            allParams.push(now, now);
          }
        }

        const sql = `INSERT INTO \`${this.table}\` (${colNames.map((c) => `\`${c}\``).join(", ")})
         VALUES ${tuples.join(", ")} ${aliasClause}
         ON DUPLICATE KEY UPDATE ${updateClause}`;

        await conn.query(sql, allParams);
      }
    });
  }

  async getRecord(key: string | number): Promise<MysqlSchemaRowRecord | undefined> {
    const pk = this.pkName;
    const [rows] = await this.queryable.query<RowDataPacket[]>(
      `SELECT * FROM \`${this.table}\` WHERE \`${pk}\` = ?`,
      [key],
    );
    const row = rows[0];
    if (!row) return undefined;
    const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);
    const now = Date.now();
    if (expiresAt !== undefined && expiresAt <= now) {
      await this.queryable.query(
        `DELETE FROM \`${this.table}\` WHERE \`${pk}\` = ? AND \`expires_at\` IS NOT NULL AND \`expires_at\` <= ?`,
        [key, now],
      );
      return undefined;
    }

    return {
      key: this.parsePk(row[pk]),
      value: row.value,
      columns: this.parseColumns(row as Record<string, unknown>),
      expiresAt,
    };
  }

  async getRecords(keys: (string | number)[]): Promise<(MysqlSchemaRowRecord | undefined)[]> {
    if (keys.length === 0) return [];
    const pk = this.pkName;
    const now = Date.now();
    const byKey = new Map<string | number, MysqlSchemaRowRecord>();
    const expiredKeys: (string | number)[] = [];
    const CHUNK_SIZE = 500;
    for (let i = 0; i < keys.length; i += CHUNK_SIZE) {
      const chunk = keys.slice(i, i + CHUNK_SIZE);
      const [rows] = await this.queryable.query<RowDataPacket[]>(
        `SELECT * FROM \`${this.table}\` WHERE \`${pk}\` IN (?)`,
        [chunk],
      );
      for (const row of rows) {
        const parsedKey = this.parsePk(row[pk]);
        const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);
        if (expiresAt !== undefined && expiresAt <= now) {
          expiredKeys.push(parsedKey);
          continue;
        }
        byKey.set(parsedKey, {
          key: parsedKey,
          value: row.value,
          columns: this.parseColumns(row as Record<string, unknown>),
          expiresAt,
        });
      }
    }
    if (expiredKeys.length > 0) {
      const CHUNK_SIZE = 500;
      for (let i = 0; i < expiredKeys.length; i += CHUNK_SIZE) {
        const chunk = expiredKeys.slice(i, i + CHUNK_SIZE);
        await this.queryable.query(
          `DELETE FROM \`${this.table}\` WHERE \`${pk}\` IN (?) AND \`expires_at\` IS NOT NULL AND \`expires_at\` <= ?`,
          [chunk, now],
        );
      }
    }
    return keys.map((k) => byKey.get(k));
  }

  async getRecordByKey(keyName: string, keyValue: unknown): Promise<MysqlSchemaRowRecord | undefined> {
    const pk = this.pkName;
    if (keyName === pk) {
      return this.getRecord(keyValue as string | number);
    }
    if (!Object.hasOwn(this.secondaryKeys, keyName)) {
      throw new KvdbConfigError(`Unknown key: ${keyName}`);
    }
    const param = this.serializeColumnValue(keyName, keyValue);
    const [rows] = await this.queryable.query<RowDataPacket[]>(
      `SELECT * FROM \`${this.table}\` WHERE \`${keyName}\` = ? AND (\`expires_at\` IS NULL OR \`expires_at\` > ?) LIMIT 1`,
      [param, Date.now()],
    );
    const row = rows[0];
    if (!row) return undefined;
    const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);

    return {
      key: this.parsePk(row[pk]),
      value: row.value,
      columns: this.parseColumns(row as Record<string, unknown>),
      expiresAt,
    };
  }

  async delete(key: string | number): Promise<boolean> {
    const pk = this.pkName;
    const [result] = await this.queryable.query<ResultSetHeader>(
      `DELETE FROM \`${this.table}\` WHERE \`${pk}\` = ?`,
      [key],
    );
    return result.affectedRows > 0;
  }

  async deleteRecords(keys: (string | number)[]): Promise<number> {
    if (keys.length === 0) return 0;
    const pk = this.pkName;
    let total = 0;
    const CHUNK_SIZE = 500;
    for (let i = 0; i < keys.length; i += CHUNK_SIZE) {
      const chunk = keys.slice(i, i + CHUNK_SIZE);
      const [result] = await this.queryable.query<ResultSetHeader>(
        `DELETE FROM \`${this.table}\` WHERE \`${pk}\` IN (?)`,
        [chunk],
      );
      total += result.affectedRows;
    }
    return total;
  }

  async clear(): Promise<void> {
    await this.queryable.query(`DELETE FROM \`${this.table}\``);
  }

  async find(
    where: QueryNode,
    options: FindOptions = {},
  ): Promise<Array<{ key: string | number; value: string; columns: Record<string, unknown> }>> {
    validateQueryColumns(where, this.schema);
    const dialect = this.buildDialect();
    const compiled = compileWhere(where, dialect);
    const params: unknown[] = [Date.now(), ...compiled.params];
    const pk = this.pkName;
    const selectPaths = parseSelectPaths(options.select);
    const selectCols = selectPaths
      ? [
          `\`${pk}\``,
          ...Object.keys(this.secondaryKeys).map((c) => `\`${c}\``),
          `${dialect.selectValueExpr(selectPaths, "value")} AS \`_proj\``,
        ].join(", ")
      : "*";

    let sql = `SELECT ${selectCols} FROM \`${this.table}\` WHERE (\`expires_at\` IS NULL OR \`expires_at\` > ?) AND (${compiled.sql})`;
    if (options.sort && options.sort.length > 0) {
      sql += ` ORDER BY ${compileOrderBy(options.sort, dialect)}`;
    }
    if (options.limit !== undefined) {
      sql += ` LIMIT ?`;
      params.push(options.limit);
    }
    if (options.offset !== undefined) {
      if (options.limit === undefined) {
        sql += ` LIMIT 18446744073709551615 OFFSET ?`;
      } else {
        sql += ` OFFSET ?`;
      }
      params.push(options.offset);
    }

    const [rows] = await this.queryable.query<RowDataPacket[]>(sql, params);
    return rows.map((row) => ({
      key: this.parsePk(row[pk]),
      value: selectPaths
        ? reconstructProjectedValueJson(row._proj, selectPaths)
        : (row.value as string),
      columns: this.parseColumns(row as Record<string, unknown>),
    }));
  }

  async *findCursor(
    where: QueryNode,
    options: FindOptions = {},
  ): AsyncGenerator<{
    key: string | number;
    value: string;
    columns: Record<string, unknown>;
  }> {
    validateQueryColumns(where, this.schema);
    const dialect = this.buildDialect();
    const pk = this.pkName;
    const selectPaths = parseSelectPaths(options.select);
    const selectCols = selectPaths
      ? [
          `\`${pk}\``,
          ...Object.keys(this.secondaryKeys).map((c) => `\`${c}\``),
          `${dialect.selectValueExpr(selectPaths, "value")} AS \`_proj\``,
        ].join(", ")
      : "*";
    yield* streamSqlCursor<
      RowDataPacket,
      { key: string | number; value: string; columns: Record<string, unknown> }
    >({
      dialectName: "mysql",
      dialect,
      selectCols,
      tableRef: `\`${this.table}\``,
      pkExpr: `\`${pk}\``,
      where,
      options,
      quoteIdent: (ident) => `\`${ident}\``,
      queryRows: async (sql, params) => {
        const [rows] = await this.queryable.query<RowDataPacket[]>(sql, params);
        return rows;
      },
      extractPk: (row) => this.parsePk(row[pk]),
      mapRow: (row) => ({
        key: this.parsePk(row[pk]),
        value: selectPaths
          ? reconstructProjectedValueJson(row._proj, selectPaths)
          : (row.value as string),
        columns: this.parseColumns(row as Record<string, unknown>),
      }),
    });
  }

  async count(where: QueryNode): Promise<number> {
    validateQueryColumns(where, this.schema);
    const dialect = this.buildDialect();
    const compiled = compileWhere(where, dialect);
    const params: unknown[] = [Date.now(), ...compiled.params];

    const sql = `SELECT COUNT(*) AS count FROM \`${this.table}\` WHERE (\`expires_at\` IS NULL OR \`expires_at\` > ?) AND (${compiled.sql})`;
    const [rows] = await this.queryable.query<RowDataPacket[]>(sql, params);
    return Number((rows[0] as { count?: unknown } | undefined)?.count ?? 0);
  }

  async countByColumn(columnName: string): Promise<Record<string, number>> {
    if (columnName !== this.pkName && !Object.hasOwn(this.secondaryKeys, columnName)) {
      throw new KvdbConfigError(`Unknown key: ${columnName}`);
    }
    const colType =
      columnName === this.pkName
        ? (this.schema.primaryKey?.type ?? "string")
        : this.secondaryKeys[columnName]?.type;
    const [rows] = await this.queryable.query<RowDataPacket[]>(
      `SELECT \`${columnName}\` AS k, COUNT(*) AS count FROM \`${this.table}\` WHERE (\`expires_at\` IS NULL OR \`expires_at\` > ?) GROUP BY \`${columnName}\``,
      [Date.now()],
    );
    const counts: Record<string, number> = {};
    for (const row of rows) {
      if (row.k === null || row.k === undefined) continue;
      const keyStr = normalizeGroupCountKey(row.k, colType);
      counts[keyStr] = (counts[keyStr] ?? 0) + Number(row.count);
    }
    return counts;
  }

  async getExistingKeys(keys: (string | number)[]): Promise<Set<string | number>> {
    const existing = new Set<string | number>();
    if (keys.length === 0) return existing;
    const pk = this.pkName;
    const now = Date.now();
    const CHUNK_SIZE = 500;
    for (let i = 0; i < keys.length; i += CHUNK_SIZE) {
      const chunk = keys.slice(i, i + CHUNK_SIZE);
      const [rows] = await this.queryable.query<RowDataPacket[]>(
        `SELECT \`${pk}\` FROM \`${this.table}\` WHERE \`${pk}\` IN (?) AND (\`expires_at\` IS NULL OR \`expires_at\` > ?)`,
        [chunk, now],
      );
      for (const row of rows) {
        existing.add(this.parsePk(row[pk]));
      }
    }
    return existing;
  }

  async updateRecord(
    key: string | number,
    mutate: (current: MysqlSchemaRowRecord | undefined) => UpdateResult,
  ): Promise<void> {
    const pk = this.pkName;
    const MAX_INSERT_RACE_ATTEMPTS = 25;
    for (let attempt = 0; attempt < MAX_INSERT_RACE_ATTEMPTS; attempt++) {
      try {
        await this.runWithTxConn(async (conn) => {
          const now = Date.now();
          const [rows] = await conn.query<RowDataPacket[]>(
            `SELECT * FROM \`${this.table}\` WHERE \`${pk}\` = ? FOR UPDATE`,
            [key],
          );

          let current: MysqlSchemaRowRecord | undefined;
          const row = rows[0];
          if (row) {
            const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);
            if (expiresAt !== undefined && expiresAt <= now) {
              await conn.query(`DELETE FROM \`${this.table}\` WHERE \`${pk}\` = ?`, [key]);
            } else {
              current = {
                key: this.parsePk(row[pk]),
                value: row.value as string,
                columns: this.parseColumns(row as Record<string, unknown>),
                expiresAt,
              };
            }
          }

          const next = mutate(current);
          if (isImmediateExpiryTtl(next.ttlMs)) {
            if (current !== undefined) {
              await conn.query(`DELETE FROM \`${this.table}\` WHERE \`${pk}\` = ?`, [key]);
            }
            return;
          }
          const nextExpiresAt = expiresAtFromTtl(next.ttlMs, now);
          const cols =
            next.columns !== undefined
              ? { ...(current ? current.columns : {}), ...next.columns }
              : current
                ? current.columns
                : {};

          const keyCols = Object.keys(this.secondaryKeys);
          const serializedCols = keyCols.map((name) => this.serializeColumnValue(name, cols[name]));

          if (current !== undefined) {
            const updateCols = [...keyCols, "value", "expires_at"];
            const updateParams: unknown[] = [...serializedCols, next.value, nextExpiresAt ?? null];
            if (this.hasTimestamps) {
              updateCols.push("updated_at");
              updateParams.push(now);
            }
            updateParams.push(key);
            const setSql = updateCols.map((c) => `\`${c}\` = ?`).join(", ");
            await conn.query(
              `UPDATE \`${this.table}\` SET ${setSql} WHERE \`${pk}\` = ?`,
              updateParams,
            );
            return;
          }

          const colNames = [pk, ...keyCols, "value", "expires_at"];
          if (this.hasTimestamps) colNames.push("created_at", "updated_at");
          const placeholders = colNames.map(() => "?").join(", ");
          const values = [
            key,
            ...serializedCols,
            next.value,
            nextExpiresAt ?? null,
          ];
          if (this.hasTimestamps) {
            values.push(now, now);
          }

          await conn.query(
            `INSERT INTO \`${this.table}\` (${colNames.map((c) => `\`${c}\``).join(", ")})
             VALUES (${placeholders})`,
            values,
          );
        });
        return;
      } catch (err: unknown) {
        const mysqlErr = err as MysqlErrorLike | null | undefined;
        const isRetryableConflict =
          mysqlErr?.errno === 1062 ||
          mysqlErr?.errno === 1213 ||
          mysqlErr?.code === "ER_DUP_ENTRY" ||
          mysqlErr?.code === "ER_LOCK_DEADLOCK";
        if (isRetryableConflict && !this.txContext?.getStore()) {
          if (attempt + 1 < MAX_INSERT_RACE_ATTEMPTS) {
            await new Promise((resolve) => setTimeout(resolve, 1 + Math.floor(Math.random() * 5)));
            continue;
          }
          throw new KvdbConnectionError(
            `updateRecord("${key}") exceeded ${MAX_INSERT_RACE_ATTEMPTS} attempts under write contention`,
            { cause: err, detailCode: "WRITE_CONTENTION" },
          );
        }
        throw err;
      }
    }
  }

  async addKey(name: string, definition: KeyDefinition): Promise<void> {
    const evolved = evolveSchemaAddKey(this.schema, name, definition);
    if (schemasEqual(this.schema, evolved)) return;

    const needsJsonBackfill =
      definition.type === "json" &&
      definition.default !== undefined &&
      definition.default !== null;
    const deferNotNull = needsJsonBackfill && definition.nullable === false;

    const colSql = `\`${name}\` ${mysqlType(definition.type)}${definition.nullable === false && !deferNotNull ? " NOT NULL" : ""}${definition.default !== undefined && definition.type !== "json" ? ` DEFAULT ${mysqlDefault(definition.default)}` : ""}`;
    try {
      await this.queryable.query(`ALTER TABLE \`${this.table}\` ADD COLUMN ${colSql}`);
    } catch (err: unknown) {
      const mysqlErr = err as MysqlErrorLike | null | undefined;
      // Idempotent retry: MySQL DDL auto-commits, so a prior partial addKey() may have added the column
      if (mysqlErr?.errno !== 1060 && mysqlErr?.code !== "ER_DUP_FIELDNAME") {
        throw err;
      }
    }

    if (needsJsonBackfill) {
      await this.queryable.query(
        `UPDATE \`${this.table}\` SET \`${name}\` = ? WHERE \`${name}\` IS NULL`,
        [serialize(definition.default)],
      );
      if (deferNotNull) {
        await this.queryable.query(
          `ALTER TABLE \`${this.table}\` MODIFY COLUMN \`${name}\` ${mysqlType(definition.type)} NOT NULL`,
        );
      }
    }

    if (definition.index) {
      const idxOpts = typeof definition.index === "object" ? definition.index : {};
      const rawIdxName = idxOpts.name ?? `${this.table}_${name}_idx`;
      if (!IDENTIFIER.test(rawIdxName)) {
        throw new KvdbConfigError(`Invalid index name: ${JSON.stringify(rawIdxName)}`);
      }
      const idxName = sharedSafeIndexName(rawIdxName, 64);
      try {
        await this.queryable.query(
          `CREATE ${idxOpts.unique ? "UNIQUE " : ""}INDEX \`${idxName}\` ON \`${this.table}\` (\`${name}\`)`,
        );
      } catch (err: unknown) {
        const mysqlErr = err as MysqlErrorLike | null | undefined;
        if (
          mysqlErr?.errno !== 1061 &&
          mysqlErr?.code !== "ER_DUP_KEYNAME" &&
          !String(mysqlErr?.message).includes("Duplicate key name")
        ) {
          throw err;
        }
        await this.assertMatchingMysqlIndex(idxName, [name], Boolean(idxOpts.unique), err);
      }
    }

    this.schema = evolved as unknown as TableSchema<Columns>;
    await this.queryable.query(
      `UPDATE \`kvdb_schema_registry\` SET \`schema_json\` = ? WHERE \`logical_name\` = ?`,
      [JSON.stringify(this.schema), this.logicalName],
    );
  }

  async addIndex(definition: TableIndexDefinition | MultiKeyIndexDefinition): Promise<void> {
    const evolved = evolveSchemaAddIndex(this.schema, definition);
    if (schemasEqual(this.schema, evolved)) return;

    const cols = definition.keys;
    const rawIdxName = definition.name ?? `${this.table}_${cols.join("_")}_idx`;
    if (!IDENTIFIER.test(rawIdxName)) {
      throw new KvdbConfigError(`Invalid index name: ${JSON.stringify(rawIdxName)}`);
    }
    const idxName = sharedSafeIndexName(rawIdxName, 64);
    try {
      await this.queryable.query(
        `CREATE ${definition.unique ? "UNIQUE " : ""}INDEX \`${idxName}\` ON \`${this.table}\` (${cols.map((c) => `\`${c}\``).join(", ")})`,
      );
    } catch (err: unknown) {
      const mysqlErr = err as MysqlErrorLike | null | undefined;
      if (
        mysqlErr?.errno !== 1061 &&
        mysqlErr?.code !== "ER_DUP_KEYNAME" &&
        !String(mysqlErr?.message).includes("Duplicate key name")
      ) {
        throw err;
      }
      await this.assertMatchingMysqlIndex(idxName, cols, Boolean(definition.unique), err);
    }

    this.schema = evolved as unknown as TableSchema<Columns>;
    await this.queryable.query(
      `UPDATE \`kvdb_schema_registry\` SET \`schema_json\` = ? WHERE \`logical_name\` = ?`,
      [JSON.stringify(this.schema), this.logicalName],
    );
  }

  private async assertMatchingMysqlIndex(
    indexName: string,
    expectedCols: readonly string[],
    expectedUnique: boolean,
    originalError: unknown,
  ): Promise<void> {
    const [rows] = await this.queryable.query(
      `SELECT COLUMN_NAME, NON_UNIQUE, SEQ_IN_INDEX
       FROM information_schema.statistics
       WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME = ?
       ORDER BY SEQ_IN_INDEX ASC`,
      [this.table, indexName],
    );
    const list = Array.isArray(rows)
      ? (rows as Array<{ COLUMN_NAME?: string; NON_UNIQUE?: number | string }>)
      : [];
    if (list.length === 0) {
      throw originalError;
    }
    const actualCols = list.map((r) => r.COLUMN_NAME);
    const actualUnique = Number(list[0]!.NON_UNIQUE) === 0;
    const matches =
      actualUnique === expectedUnique &&
      actualCols.length === expectedCols.length &&
      actualCols.every((c, i) => c === expectedCols[i]);
    if (!matches) {
      throw new KvdbConfigError(
        `Existing MySQL index "${indexName}" on "${this.table}" does not match requested definition ` +
          `(expected columns=[${expectedCols.join(", ")}] unique=${expectedUnique}, ` +
          `found columns=[${actualCols.join(", ")}] unique=${actualUnique})`,
      );
    }
  }

  private parsePk(val: unknown): string | number {
    const pkType = this.schema.primaryKey?.type ?? "string";
    return pkType === "integer" ? Number(val) : String(val);
  }

  private serializeColumnValue(name: string, val: unknown): unknown {
    const def = this.secondaryKeys[name];
    if (!def) return val ?? null;
    const finalVal = val === undefined ? applyMissingColumnDefault(def) : val;
    if (finalVal === null) return null;
    if (def.type === "json") {
      return serialize(finalVal);
    }
    if (def.type === "boolean") {
      return finalVal ? 1 : 0;
    }
    return finalVal;
  }

  private parseColumns(row: Record<string, unknown>): Record<string, unknown> {
    const columns: Record<string, unknown> = {};
    for (const [name, definition] of Object.entries(this.secondaryKeys)) {
      const raw = row[name];
      if (raw === undefined || raw === null) {
        columns[name] = raw === null ? null : applyMissingColumnDefault(definition);
      } else if (definition.type === "integer" || definition.type === "number") {
        columns[name] = Number(raw);
      } else if (definition.type === "boolean") {
        columns[name] = Boolean(raw);
      } else if (definition.type === "json") {
        if (typeof raw === "string") {
          try {
            columns[name] = deserialize(raw);
          } catch {
            columns[name] = raw;
          }
        } else {
          columns[name] = raw;
        }
      } else {
        columns[name] = raw;
      }
    }
    return columns;
  }
}
