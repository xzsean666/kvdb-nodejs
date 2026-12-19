// PostgreSQL physical Multi-Key / SchemaTableDriver implementation.

import { AsyncLocalStorage } from "node:async_hooks";
import type { Pool, PoolClient } from "pg";
import type { SchemaTableDriver, UpdateResult } from "../types.js";
import type { QueryNode, FindOptions } from "../../query/ast.js";
import { compileWhere, compileOrderBy } from "../../query/compiler.js";
import { parseSelectPaths, reconstructProjectedValueJson } from "../../query/projection.js";
import { PostgresDialect } from "./dialect.js";
import { expiresAtFromTtl, isImmediateExpiryTtl } from "../../core/expiry.js";
import { KvdbConfigError, KvdbConnectionError } from "../../core/errors.js";
import { compareKeysDeterministic } from "../../core/batcher.js";
import { serialize } from "../../core/serializer.js";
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
  SQL_IDENTIFIER as IDENTIFIER,
  applyMissingColumnDefault,
  formatSqlDefault,
  normalizeGroupCountKey,
  safeIndexName,
  validateQueryColumns,
} from "../shared/schema-helpers.js";
import { streamSqlCursor } from "../shared/sql-cursor.js";
import { SavepointQueue, runWithAsyncSavepoint } from "../shared/sql-driver-utils.js";

export interface PostgresTxFrame {
  client: PoolClient;
  savepointQueue: SavepointQueue;
}

export type PgSchemaRowRecord = {
  key: string | number;
  value: string;
  columns: Record<string, unknown>;
  expiresAt?: number;
};

const KEY_ARRAY_CHUNK_SIZE = 5000;

function parseSafeInteger(val: unknown): string | number {
  if (typeof val === "number") return val;
  if (typeof val === "string") {
    const trimmed = val.trim();
    const num = Number(trimmed);
    return Number.isSafeInteger(num) && String(num) === trimmed ? num : trimmed;
  }
  if (typeof val === "bigint") {
    const num = Number(val);
    return Number.isSafeInteger(num) ? num : val.toString();
  }
  const num = Number(val);
  return Number.isSafeInteger(num) ? num : String(val);
}

export class PostgresSchemaTable<Columns extends Record<string, unknown>>
  implements SchemaTableDriver<unknown, Columns>
{
  schema: TableSchema<Columns>;

  constructor(
    private readonly pool: Pool,
    private readonly table: string,
    private readonly logicalName: string,
    schema: TableSchema<Columns>,
    private readonly txContext?: AsyncLocalStorage<PostgresTxFrame>,
  ) {
    this.schema = schema;
  }

  private get queryable(): Pick<Pool, "query"> {
    return this.txContext?.getStore()?.client ?? this.pool;
  }

  private async runWithTxClient<T>(fn: (client: PoolClient) => Promise<T>): Promise<T> {
    const existing = this.txContext?.getStore();
    if (existing) {
      return existing.savepointQueue.run(() =>
        runWithAsyncSavepoint((sql) => existing.client.query(sql), "kvdb_ssp", () =>
          fn(existing.client),
        ),
      );
    }
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const res = await fn(client);
      await client.query("COMMIT");
      return res;
    } catch (err) {
      await client.query("ROLLBACK").catch(() => {});
      throw err;
    } finally {
      client.release();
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

  private createDialect(): PostgresDialect {
    const jsonCols = new Set<string>();
    const nonStringCols = new Set<string>();
    for (const [name, def] of Object.entries(this.secondaryKeys)) {
      if (def.type === "json") jsonCols.add(name);
      if (def.type !== "string") nonStringCols.add(name);
    }
    const pkName = this.schema.primaryKey?.name;
    if (pkName && this.schema.primaryKey?.type && this.schema.primaryKey.type !== "string") {
      nonStringCols.add(pkName);
    }
    return new PostgresDialect(
      "value",
      jsonCols.size > 0 ? jsonCols : undefined,
      nonStringCols.size > 0 ? nonStringCols : undefined,
    );
  }

  private serializeColumnValue(name: string, val: unknown): unknown {
    const def = this.secondaryKeys[name]!;
    const resolvedVal = val === undefined ? applyMissingColumnDefault(def) : val;
    if (resolvedVal === null) return null;
    if (def.type === "json") return serialize(resolvedVal);
    return resolvedVal;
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
    const names = Object.keys(this.secondaryKeys);
    const now = Date.now();
    const fields = [pk, ...names, "value", "expires_at"];
    if (this.hasTimestamps) fields.push("created_at", "updated_at");
    const params: unknown[] = [key];

    for (const name of names) {
      params.push(this.serializeColumnValue(name, columns[name]));
    }

    params.push(value);
    params.push(expiresAtFromTtl(ttlMs, now) ?? null);
    if (this.hasTimestamps) {
      params.push(now);
      params.push(now);
    }

    const placeholders = fields.map((_, i) => `$${i + 1}`).join(", ");
    const updateClausesList = [...names, "value", "expires_at"];
    if (this.hasTimestamps) updateClausesList.push("updated_at");
    const updateClauses = updateClausesList
      .map((field) => `"${field}" = EXCLUDED."${field}"`)
      .join(", ");

    const sql = `INSERT INTO "${this.table}" (${fields.map((f) => `"${f}"`).join(", ")})
      VALUES (${placeholders})
      ON CONFLICT ("${pk}") DO UPDATE SET ${updateClauses}`;

    await this.queryable.query(sql, params);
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
    // Deduplicate by primary key (last write wins) to avoid PG 21000 ON CONFLICT error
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
    await this.runWithTxClient(async (client) => {
      const pk = this.pkName;
      if (expiredKeys.length > 0) {
        for (let i = 0; i < expiredKeys.length; i += KEY_ARRAY_CHUNK_SIZE) {
          const chunk = expiredKeys.slice(i, i + KEY_ARRAY_CHUNK_SIZE);
          await client.query(`DELETE FROM "${this.table}" WHERE "${pk}" = ANY($1)`, [chunk]);
        }
      }
      if (sortedItems.length === 0) return;

      const names = Object.keys(this.secondaryKeys);
      const fields = [pk, ...names, "value", "expires_at"];
      if (this.hasTimestamps) fields.push("created_at", "updated_at");
      const updateClausesList = [...names, "value", "expires_at"];
      if (this.hasTimestamps) updateClausesList.push("updated_at");
      const updateClauses = updateClausesList
        .map((field) => `"${field}" = EXCLUDED."${field}"`)
        .join(", ");
      const now = Date.now();

      const colsPerRow = fields.length;
      const CHUNK_SIZE = Math.max(1, Math.min(200, Math.floor(60_000 / colsPerRow)));
      for (let i = 0; i < sortedItems.length; i += CHUNK_SIZE) {
        const chunk = sortedItems.slice(i, i + CHUNK_SIZE);
        const params: unknown[] = [];
        const valueTuples: string[] = [];

        for (const item of chunk) {
          const tuplePlaceholders: string[] = [];
          params.push(item.key);
          tuplePlaceholders.push(`$${params.length}`);

          for (const name of names) {
            params.push(this.serializeColumnValue(name, item.columns[name]));
            tuplePlaceholders.push(`$${params.length}`);
          }

          params.push(item.value);
          tuplePlaceholders.push(`$${params.length}`);
          params.push(expiresAtFromTtl(item.ttlMs, now) ?? null);
          tuplePlaceholders.push(`$${params.length}`);
          if (this.hasTimestamps) {
            params.push(now);
            tuplePlaceholders.push(`$${params.length}`);
            params.push(now);
            tuplePlaceholders.push(`$${params.length}`);
          }

          valueTuples.push(`(${tuplePlaceholders.join(", ")})`);
        }

        const sql = `INSERT INTO "${this.table}" (${fields.map((f) => `"${f}"`).join(", ")})
          VALUES ${valueTuples.join(",\n")}
          ON CONFLICT ("${pk}") DO UPDATE SET ${updateClauses}`;

        await client.query(sql, params);
      }
    });
  }

  async getRecord(key: string | number): Promise<PgSchemaRowRecord | undefined> {
    const pk = this.pkName;
    const result = await this.queryable.query<Record<string, unknown>>(
      `SELECT * FROM "${this.table}" WHERE "${pk}" = $1`,
      [key],
    );
    const row = result.rows[0];
    if (!row) return undefined;

    const expiry = row.expires_at === null ? null : Number(row.expires_at);
    const now = Date.now();
    if (expiry !== null && expiry <= now) {
      await this.queryable.query(
        `DELETE FROM "${this.table}" WHERE "${pk}" = $1 AND "expires_at" IS NOT NULL AND "expires_at" <= $2`,
        [key, now],
      );
      return undefined;
    }

    return {
      key: this.parsePk(row[pk]),
      value: row.value as string,
      columns: this.parseColumns(row),
      expiresAt: expiry ?? undefined,
    };
  }

  async getRecords(keys: (string | number)[]): Promise<(PgSchemaRowRecord | undefined)[]> {
    if (keys.length === 0) return [];
    const pk = this.pkName;
    const now = Date.now();
    const byKey = new Map<string | number, PgSchemaRowRecord>();
    const expiredKeys: (string | number)[] = [];
    for (let i = 0; i < keys.length; i += KEY_ARRAY_CHUNK_SIZE) {
      const chunk = keys.slice(i, i + KEY_ARRAY_CHUNK_SIZE);
      const result = await this.queryable.query<Record<string, unknown>>(
        `SELECT * FROM "${this.table}" WHERE "${pk}" = ANY($1)`,
        [chunk],
      );
      for (const row of result.rows) {
        const parsedKey = this.parsePk(row[pk]);
        const expiry = row.expires_at === null ? null : Number(row.expires_at);
        if (expiry !== null && expiry <= now) {
          expiredKeys.push(parsedKey);
          continue;
        }
        byKey.set(parsedKey, {
          key: parsedKey,
          value: row.value as string,
          columns: this.parseColumns(row),
          expiresAt: expiry ?? undefined,
        });
      }
    }
    if (expiredKeys.length > 0) {
      for (let i = 0; i < expiredKeys.length; i += KEY_ARRAY_CHUNK_SIZE) {
        const chunk = expiredKeys.slice(i, i + KEY_ARRAY_CHUNK_SIZE);
        await this.queryable.query(
          `DELETE FROM "${this.table}" WHERE "${pk}" = ANY($1) AND "expires_at" IS NOT NULL AND "expires_at" <= $2`,
          [chunk, now],
        );
      }
    }
    return keys.map((k) => byKey.get(k));
  }

  async getRecordByKey(keyName: string, keyValue: unknown): Promise<PgSchemaRowRecord | undefined> {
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
          ? serialize(keyValue)
          : keyValue;

    const result = await this.queryable.query<Record<string, unknown>>(
      `SELECT * FROM "${this.table}" WHERE "${keyName}" = $1 AND ("expires_at" IS NULL OR "expires_at" > $2) LIMIT 1`,
      [param, Date.now()],
    );
    const row = result.rows[0];
    if (!row) return undefined;

    const expiry = row.expires_at === null ? null : Number(row.expires_at);
    return {
      key: this.parsePk(row[pk]),
      value: row.value as string,
      columns: this.parseColumns(row),
      expiresAt: expiry ?? undefined,
    };
  }

  async updateRecord(
    key: string | number,
    mutate: (current: PgSchemaRowRecord | undefined) => UpdateResult,
  ): Promise<void> {
    const MAX_INSERT_RACE_ATTEMPTS = 25;
    for (let attempt = 0; attempt < MAX_INSERT_RACE_ATTEMPTS; attempt++) {
      const done = await this.runWithTxClient(async (client) => {
        const pk = this.pkName;
        const result = await client.query<Record<string, unknown>>(
          `SELECT * FROM "${this.table}" WHERE "${pk}" = $1 FOR UPDATE`,
          [key],
        );
        const row = result.rows[0];
        const now = Date.now();
        let current: PgSchemaRowRecord | undefined;
        if (row) {
          const expiry = row.expires_at === null ? null : Number(row.expires_at);
          if (expiry !== null && expiry <= now) {
            await client.query(`DELETE FROM "${this.table}" WHERE "${pk}" = $1`, [key]);
          } else {
            current = {
              key: this.parsePk(row[pk]),
              value: row.value as string,
              columns: this.parseColumns(row),
              expiresAt: expiry ?? undefined,
            };
          }
        }
        const next = mutate(current);
        if (isImmediateExpiryTtl(next.ttlMs)) {
          if (current !== undefined) {
            await client.query(`DELETE FROM "${this.table}" WHERE "${pk}" = $1`, [key]);
          }
          return true;
        }
        const names = Object.keys(this.secondaryKeys);
        const cols =
          next.columns !== undefined
            ? { ...(current ? current.columns : {}), ...next.columns }
            : current
              ? current.columns
              : {};
        const colValues: unknown[] = [];
        for (const name of names) {
          colValues.push(this.serializeColumnValue(name, cols[name]));
        }
        const nextValue = next.value;
        const nextExpiresAt = expiresAtFromTtl(next.ttlMs, now) ?? null;

        if (current !== undefined) {
          const updateFields = [...names, "value", "expires_at"];
          const updateParams: unknown[] = [key, ...colValues, nextValue, nextExpiresAt];
          if (this.hasTimestamps) {
            updateFields.push("updated_at");
            updateParams.push(now);
          }
          const setClauses = updateFields
            .map((field, i) => `"${field}" = $${i + 2}`)
            .join(", ");
          await client.query(
            `UPDATE "${this.table}" SET ${setClauses} WHERE "${pk}" = $1`,
            updateParams,
          );
          return true;
        }

        const fields = [pk, ...names, "value", "expires_at"];
        const params: unknown[] = [key, ...colValues, nextValue, nextExpiresAt];
        if (this.hasTimestamps) {
          fields.push("created_at", "updated_at");
          params.push(now, now);
        }
        const placeholders = fields.map((_, i) => `$${i + 1}`).join(", ");
        const insertRes = await client.query(
          `INSERT INTO "${this.table}" (${fields.map((f) => `"${f}"`).join(", ")})
           VALUES (${placeholders})
           ON CONFLICT ("${pk}") DO NOTHING`,
          params,
        );
        return (insertRes.rowCount ?? 0) > 0;
      });
      if (done) return;
    }
    throw new KvdbConnectionError(
      `updateRecord("${key}") exceeded ${MAX_INSERT_RACE_ATTEMPTS} insert contention retries`,
      { detailCode: "WRITE_CONTENTION" },
    );
  }

  async delete(key: string | number): Promise<boolean> {
    const pk = this.pkName;
    const result = await this.queryable.query(
      `DELETE FROM "${this.table}" WHERE "${pk}" = $1`,
      [key],
    );
    return (result.rowCount ?? 0) > 0;
  }

  async deleteRecords(keys: (string | number)[]): Promise<number> {
    if (keys.length === 0) return 0;
    const pk = this.pkName;
    let total = 0;
    for (let i = 0; i < keys.length; i += KEY_ARRAY_CHUNK_SIZE) {
      const chunk = keys.slice(i, i + KEY_ARRAY_CHUNK_SIZE);
      const result = await this.queryable.query(
        `DELETE FROM "${this.table}" WHERE "${pk}" = ANY($1)`,
        [chunk],
      );
      total += result.rowCount ?? 0;
    }
    return total;
  }

  async clear(): Promise<void> {
    await this.queryable.query(`DELETE FROM "${this.table}"`);
  }

  async find(
    where: QueryNode,
    options: FindOptions = {},
  ): Promise<Array<{ key: string | number; value: string; columns: Record<string, unknown> }>> {
    validateQueryColumns(where, this.schema);
    const dialect = this.createDialect();
    const compiled = compileWhere(where, dialect);
    const params: unknown[] = [...compiled.params];
    const nowIdx = params.push(Date.now());
    const pk = this.pkName;
    const selectPaths = parseSelectPaths(options.select);
    const selectCols = selectPaths
      ? [
          `"${pk}"`,
          ...Object.keys(this.secondaryKeys).map((c) => `"${c}"`),
          `${dialect.selectValueExpr(selectPaths, "value")} AS "_proj"`,
        ].join(", ")
      : "*";

    let sql = `SELECT ${selectCols} FROM "${this.table}" WHERE ("expires_at" IS NULL OR "expires_at" > $${nowIdx}) AND (${compiled.sql})`;
    if (options.sort && options.sort.length > 0) {
      sql += ` ORDER BY ${compileOrderBy(options.sort, dialect)}`;
    }
    if (options.limit !== undefined) sql += ` LIMIT $${params.push(options.limit)}`;
    if (options.offset !== undefined) sql += ` OFFSET $${params.push(options.offset)}`;

    const result = await this.queryable.query<Record<string, unknown>>(sql, params);
    return result.rows.map((row) => ({
      key: this.parsePk(row[pk]),
      value: selectPaths
        ? reconstructProjectedValueJson(row._proj, selectPaths)
        : (row.value as string),
      columns: this.parseColumns(row),
    }));
  }

  async *findCursor(
    where: QueryNode,
    options: FindOptions = {},
  ): AsyncGenerator<{ key: string | number; value: string; columns: Record<string, unknown> }> {
    validateQueryColumns(where, this.schema);
    const dialect = this.createDialect();
    const pk = this.pkName;
    const selectPaths = parseSelectPaths(options.select);
    const selectCols = selectPaths
      ? [
          `"${pk}"`,
          ...Object.keys(this.secondaryKeys).map((c) => `"${c}"`),
          `${dialect.selectValueExpr(selectPaths, "value")} AS "_proj"`,
        ].join(", ")
      : "*";
    yield* streamSqlCursor<
      Record<string, unknown>,
      { key: string | number; value: string; columns: Record<string, unknown> }
    >({
      dialectName: "postgres",
      dialect,
      selectCols,
      tableRef: `"${this.table}"`,
      pkExpr: `"${pk}"`,
      where,
      options,
      quoteIdent: (ident) => `"${ident}"`,
      queryRows: async (sql, params) => {
        const result = await this.queryable.query<Record<string, unknown>>(sql, params);
        return result.rows;
      },
      extractPk: (row) => (typeof row[pk] === "bigint" ? row[pk].toString() : (row[pk] as string | number)),
      mapRow: (row) => ({
        key: this.parsePk(row[pk]),
        value: selectPaths
          ? reconstructProjectedValueJson(row._proj, selectPaths)
          : (row.value as string),
        columns: this.parseColumns(row),
      }),
    });
  }

  async count(where: QueryNode): Promise<number> {
    validateQueryColumns(where, this.schema);
    const dialect = this.createDialect();
    const compiled = compileWhere(where, dialect);
    const params: unknown[] = [...compiled.params];
    const nowIdx = params.push(Date.now());

    const sql = `SELECT COUNT(*) AS count FROM "${this.table}" WHERE ("expires_at" IS NULL OR "expires_at" > $${nowIdx}) AND (${compiled.sql})`;
    const result = await this.queryable.query<{ count: string | number }>(sql, params);
    return Number(result.rows[0]?.count ?? 0);
  }

  async countByColumn(columnName: string): Promise<Record<string, number>> {
    if (columnName !== this.pkName && !Object.hasOwn(this.secondaryKeys, columnName)) {
      throw new KvdbConfigError(`Unknown key: ${columnName}`);
    }
    const colType =
      columnName === this.pkName
        ? (this.schema.primaryKey?.type ?? "string")
        : this.secondaryKeys[columnName]?.type;
    const result = await this.queryable.query<{ k: unknown; count: string | number }>(
      `SELECT "${columnName}" AS k, COUNT(*) AS count FROM "${this.table}" WHERE ("expires_at" IS NULL OR "expires_at" > $1) GROUP BY "${columnName}"`,
      [Date.now()],
    );
    const counts: Record<string, number> = {};
    for (const row of result.rows) {
      if (row.k !== null && row.k !== undefined) {
        const keyStr = normalizeGroupCountKey(row.k, colType);
        counts[keyStr] = (counts[keyStr] ?? 0) + Number(row.count);
      }
    }
    return counts;
  }

  async getExistingKeys(keys: (string | number)[]): Promise<Set<string | number>> {
    const existing = new Set<string | number>();
    if (keys.length === 0) return existing;
    const pk = this.pkName;
    const now = Date.now();
    for (let i = 0; i < keys.length; i += KEY_ARRAY_CHUNK_SIZE) {
      const chunk = keys.slice(i, i + KEY_ARRAY_CHUNK_SIZE);
      const result = await this.queryable.query<Record<string, unknown>>(
        `SELECT "${pk}" FROM "${this.table}" WHERE "${pk}" = ANY($1) AND ("expires_at" IS NULL OR "expires_at" > $2)`,
        [chunk, now],
      );
      for (const row of result.rows) {
        existing.add(this.parsePk(row[pk]));
      }
    }
    return existing;
  }

  async addKey(name: string, definition: KeyDefinition): Promise<void> {
    const evolved = evolveSchemaAddKey(this.schema, name, definition);
    if (schemasEqual(this.schema, evolved)) return;

    const colSql = `"${name}" ${pgType(definition.type)}${definition.nullable === false ? " NOT NULL" : ""}${definition.default !== undefined ? ` DEFAULT ${pgDefault(definition.default, definition.type === "json")}` : ""}`;
    await this.queryable.query(`ALTER TABLE "${this.table}" ADD COLUMN IF NOT EXISTS ${colSql}`);

    if (definition.index) {
      const idxOpts = typeof definition.index === "object" ? definition.index : {};
      const rawIdxName = idxOpts.name ?? `${this.table}_${name}_idx`;
      if (!IDENTIFIER.test(rawIdxName)) {
        throw new KvdbConfigError(`Invalid index name: ${JSON.stringify(rawIdxName)}`);
      }
      const idxName = safeIndexName(rawIdxName);
      await this.queryable.query(
        `CREATE ${idxOpts.unique ? "UNIQUE " : ""}INDEX IF NOT EXISTS "${idxName}" ON "${this.table}" ("${name}")`,
      );
    }

    this.schema = evolved as unknown as TableSchema<Columns>;
    await this.queryable.query(
      "UPDATE kvdb_schema_registry SET schema_json = $1 WHERE logical_name = $2",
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
    const idxName = safeIndexName(rawIdxName);
    await this.queryable.query(
      `CREATE ${definition.unique ? "UNIQUE " : ""}INDEX IF NOT EXISTS "${idxName}" ON "${this.table}" (${cols.map((c) => `"${c}"`).join(", ")})`,
    );

    this.schema = evolved as unknown as TableSchema<Columns>;
    await this.queryable.query(
      "UPDATE kvdb_schema_registry SET schema_json = $1 WHERE logical_name = $2",
      [JSON.stringify(this.schema), this.logicalName],
    );
  }

  private parsePk(val: unknown): string | number {
    const pkType = this.schema.primaryKey?.type ?? "string";
    return pkType === "integer" ? parseSafeInteger(val) : String(val);
  }

  private parseColumns(row: Record<string, unknown>): Record<string, unknown> {
    const columns: Record<string, unknown> = {};
    for (const [name, definition] of Object.entries(this.secondaryKeys)) {
      const raw = row[name];
      if (raw === undefined) {
        columns[name] = applyMissingColumnDefault(definition);
      } else if (raw === null) {
        columns[name] = null;
      } else if (definition.type === "integer") {
        columns[name] = parseSafeInteger(raw);
      } else if (definition.type === "number") {
        columns[name] = Number(raw);
      } else if (definition.type === "boolean") {
        columns[name] = Boolean(raw);
      } else {
        // For JSONB columns, node-postgres already parses objects/arrays/numbers/booleans.
        // A string value is genuinely a JSON string scalar (e.g. "[1,2]" or "123") — preserve as-is.
        columns[name] = raw;
      }
    }
    return columns;
  }
}

export function pgType(type: string): string {
  switch (type) {
    case "integer":
      return "BIGINT";
    case "number":
      return "DOUBLE PRECISION";
    case "boolean":
      return "BOOLEAN";
    case "json":
      return "JSONB";
    case "string":
    default:
      return "TEXT";
  }
}

export function pgDefault(value: unknown, isJsonColumn?: boolean): string {
  return formatSqlDefault(value, {
    trueLiteral: "TRUE",
    falseLiteral: "FALSE",
    jsonCast: "::jsonb",
    isJsonColumn,
  });
}
