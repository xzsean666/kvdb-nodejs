// MySQL / MariaDB driver implementation based on mysql2/promise.
//
// Provides robust relational KV storage, ACID transactions with row-level locks (SELECT ... FOR UPDATE),
// dynamic Schema Table support, and AST-level JSON querying.

import { AsyncLocalStorage } from "node:async_hooks";
import type { Pool, PoolConnection, RowDataPacket, ResultSetHeader } from "mysql2/promise";
import type {
  Driver,
  DriverFactory,
  DriverCapabilities,
  ProviderName,
  UpdateMutator,
  SchemaTableDriver,
} from "../types.js";
import type { KVEntry, RawEntry } from "../../cache/types.js";
import type { QueryNode, FindOptions } from "../../query/ast.js";
import { compileWhere, compileOrderBy } from "../../query/compiler.js";
import { parseSelectPaths, reconstructProjectedValueJson } from "../../query/projection.js";
import { MysqlDialect } from "./dialect.js";
import { KvdbConfigError, KvdbConnectionError } from "../../core/errors.js";
import type {
  TableSchema,
  MultiKeySchema,
} from "../../core/table-schema.js";
import {
  validateMultiKeySchema,
  normalizeTableSchema,
  schemasEqual,
} from "../../core/table-schema.js";
import { expiresAtFromTtl, isImmediateExpiryTtl } from "../../core/expiry.js";
import { compareKeysDeterministic } from "../../core/batcher.js";
import {
  SQL_IDENTIFIER as IDENTIFIER,
  escapeSqlLike as escapeLike,
  safeIndexName as sharedSafeIndexName,
  schemaTableName as sharedSchemaTableName,
  simpleHash,
} from "../shared/schema-helpers.js";
import { streamSqlCursor } from "../shared/sql-cursor.js";
import {
  SavepointQueue,
  purgeRegisteredSqlTables,
  runWithAsyncSavepoint,
} from "../shared/sql-driver-utils.js";
import {
  MysqlSchemaTable,
  buildMysqlUpsertUpdate as buildUpsertUpdate,
  mysqlDefault,
  mysqlType,
  type MysqlTxFrame,
} from "./mysql-schema-table.js";

export interface MysqlPoolOptions {
  connectionLimit?: number;
  queueLimit?: number;
  connectTimeout?: number;
  ssl?: unknown;
}

export interface MysqlDriverOptions {
  /** MySQL connection URL (e.g., "mysql://root:password@127.0.0.1:3306/database"). */
  url?: string;
  /** Existing mysql2 Pool instance. */
  pool?: Pool;
  /** Connection pool tuning options. */
  poolOptions?: MysqlPoolOptions;
  /** Primary physical KV table name. Default "kvdb_kv". */
  table?: string;
  /** Pre-created value-path indexes (if any). */
  indexes?: string[];
}

type MysqlModule = typeof import("mysql2/promise");
type MysqlErrorLike = { code?: string; errno?: number; message?: string };

let mysqlModule: MysqlModule | undefined;

async function loadMysql(): Promise<MysqlModule> {
  if (!mysqlModule) {
    try {
      mysqlModule = await import("mysql2/promise");
    } catch {
      throw new KvdbConfigError(
        "The 'mysql2' package is required to use the MySQL driver. Install it with: pnpm add mysql2",
      );
    }
  }
  return mysqlModule;
}

const MYSQL_CAPABILITIES: DriverCapabilities = {
  nativeTtl: false,
  jsonQuery: "mysql-json",
  managesOwnPool: true,
  supportsTransactions: true,
  supportsPrefixScan: true,
};

function isTableMissingError(err: unknown): boolean {
  const e = err as MysqlErrorLike | null | undefined;
  return e?.code === "ER_NO_SUCH_TABLE" || e?.errno === 1146;
}

function safeLockName(name: string): string {
  const prefix = "kvdb_schema_";
  const raw = `${prefix}${name}`;
  if (raw.length <= 64) return raw;
  const hash = simpleHash(name);
  const maxNameLen = 64 - prefix.length - 1 - hash.length;
  return `${prefix}${name.slice(0, Math.max(0, maxNameLen))}_${hash}`;
}

export class MysqlDriverFactory implements DriverFactory {
  readonly provider: ProviderName = "mysql";
  readonly capabilities: DriverCapabilities = MYSQL_CAPABILITIES;

  constructor(private readonly options: MysqlDriverOptions) {
    if (options.table !== undefined && !IDENTIFIER.test(options.table)) {
      throw new KvdbConfigError(`Invalid table name: ${JSON.stringify(options.table)}`);
    }
  }

  async connect(): Promise<Driver> {
    const table = this.options.table ?? "kvdb_kv";
    let pool = this.options.pool;
    let ownsPool = false;

    if (!pool) {
      if (!this.options.url) {
        throw new KvdbConfigError("The MySQL driver requires a connection `url`.");
      }
      const mysql = await loadMysql();
      pool = mysql.createPool({
        uri: this.options.url,
        waitForConnections: true,
        connectionLimit: this.options.poolOptions?.connectionLimit ?? 10,
        queueLimit: this.options.poolOptions?.queueLimit ?? 0,
        connectTimeout: this.options.poolOptions?.connectTimeout,
        ssl: this.options.poolOptions?.ssl as Parameters<MysqlModule["createPool"]>[0]["ssl"],
        charset: "utf8mb4",
      }) as Pool;
      ownsPool = true;
    }

    try {
      const activePool: Pool = pool;
      let useRowAlias = false;
      try {
        const [verRows] = await activePool.query<RowDataPacket[]>("SELECT VERSION() AS v");
        const verStr = String((verRows[0] as Record<string, unknown> | undefined)?.v ?? "");
        useRowAlias = supportsMysqlRowAlias(verStr);
      } catch {
        useRowAlias = false;
      }

      await activePool.query(`
        CREATE TABLE IF NOT EXISTS \`${table}\` (
          \`key\` VARCHAR(512) PRIMARY KEY,
          \`value\` LONGTEXT NOT NULL,
          \`expires_at\` BIGINT NULL,
          \`created_at\` BIGINT NOT NULL,
          \`updated_at\` BIGINT NOT NULL,
          INDEX \`${sharedSafeIndexName(`idx_${table}_expires`, 64)}\` (\`expires_at\`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
      `);

      const driver = new MysqlDriver(activePool, table, ownsPool, useRowAlias);
      for (const path of this.options.indexes ?? []) {
        await driver.ensureIndex(path);
      }
      return driver;
    } catch (err) {
      if (ownsPool && pool) {
        await pool.end().catch(() => {});
      }
      throw err;
    }
  }
}

export class MysqlDriver implements Driver {
  readonly provider: ProviderName = "mysql";
  readonly capabilities: DriverCapabilities = MYSQL_CAPABILITIES;
  private readonly dialect = new MysqlDialect("value");
  private readonly txContext = new AsyncLocalStorage<MysqlTxFrame>();

  constructor(
    private readonly pool: Pool,
    readonly table: string,
    private readonly ownsPool: boolean = false,
    private readonly useRowAlias: boolean = false,
  ) {
    if (!IDENTIFIER.test(table)) {
      throw new KvdbConfigError(`Invalid MySQL table name: ${JSON.stringify(table)}`);
    }
  }

  private get queryable(): Pick<Pool, "query"> {
    return this.txContext.getStore()?.conn ?? this.pool;
  }

  async transaction<T>(fn: () => Promise<T>): Promise<T> {
    return this.runWithTxConn(() => fn(), true);
  }

  private async runWithTxConn<T>(
    fn: (conn: PoolConnection) => Promise<T>,
    bindContext = false,
  ): Promise<T> {
    const existing = this.txContext.getStore();
    if (existing) {
      return existing.savepointQueue.run(() =>
        runWithAsyncSavepoint(
          (sql) => existing.conn.query(sql),
          "kvdb_sp",
          () =>
            bindContext
              ? this.txContext.run(
                  { conn: existing.conn, savepointQueue: new SavepointQueue() },
                  () => fn(existing.conn),
                )
              : fn(existing.conn),
        ),
      );
    }
    const conn = await this.pool.getConnection();
    try {
      await conn.beginTransaction();
      const res = await this.txContext.run(
        { conn, savepointQueue: new SavepointQueue() },
        () => fn(conn),
      );
      await conn.commit();
      return res;
    } catch (err) {
      await conn.rollback().catch(() => {});
      throw err;
    } finally {
      conn.release();
    }
  }

  async get(key: string): Promise<RawEntry | undefined> {
    const [rows] = await this.queryable.query<RowDataPacket[]>(
      `SELECT \`value\`, \`expires_at\` FROM \`${this.table}\` WHERE \`key\` = ?`,
      [key],
    );
    const row = rows[0];
    if (!row) return undefined;
    const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);
    const now = Date.now();
    if (expiresAt !== undefined && expiresAt <= now) {
      await this.queryable.query(
        `DELETE FROM \`${this.table}\` WHERE \`key\` = ? AND \`expires_at\` IS NOT NULL AND \`expires_at\` <= ?`,
        [key, now],
      );
      return undefined;
    }
    return {
      value: row.value,
      expiresAt,
    };
  }

  async set(key: string, value: string, ttlMs?: number): Promise<void> {
    const now = Date.now();
    const expiresAt = expiresAtFromTtl(ttlMs, now);
    if (ttlMs !== undefined && (Number.isNaN(ttlMs) || ttlMs <= 0)) {
      await this.delete(key);
      return;
    }

    const { aliasClause, updateClause } = buildUpsertUpdate(
      ["value", "expires_at", "updated_at"],
      this.useRowAlias,
    );
    await this.queryable.query(
      `INSERT INTO \`${this.table}\` (\`key\`, \`value\`, \`expires_at\`, \`created_at\`, \`updated_at\`)
       VALUES (?, ?, ?, ?, ?) ${aliasClause}
       ON DUPLICATE KEY UPDATE ${updateClause}`,
      [key, value, expiresAt ?? null, now, now],
    );
  }

  async delete(key: string): Promise<boolean> {
    const [result] = await this.queryable.query<ResultSetHeader>(
      `DELETE FROM \`${this.table}\` WHERE \`key\` = ?`,
      [key],
    );
    return result.affectedRows > 0;
  }

  async has(key: string): Promise<boolean> {
    return (await this.get(key)) !== undefined;
  }

  async clear(): Promise<void> {
    await this.queryable.query(`DELETE FROM \`${this.table}\``);
  }

  async getMany(keys: string[]): Promise<(RawEntry | undefined)[]> {
    if (keys.length === 0) return [];
    const now = Date.now();
    const byKey = new Map<string, RawEntry>();
    const CHUNK_SIZE = 500;
    for (let i = 0; i < keys.length; i += CHUNK_SIZE) {
      const chunk = keys.slice(i, i + CHUNK_SIZE);
      const [rows] = await this.queryable.query<RowDataPacket[]>(
        `SELECT \`key\`, \`value\`, \`expires_at\` FROM \`${this.table}\` WHERE \`key\` IN (?)`,
        [chunk],
      );
      for (const row of rows) {
        const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);
        if (expiresAt !== undefined && expiresAt <= now) continue;
        byKey.set(row.key, { value: row.value, expiresAt });
      }
    }
    return keys.map((k) => byKey.get(k));
  }

  async setMany(entries: KVEntry[]): Promise<void> {
    if (entries.length === 0) return;
    const now = Date.now();
    // Deduplicate by key (last write wins) before splitting into expired vs live
    const deduped = new Map<string, KVEntry>();
    for (const entry of entries) {
      deduped.set(entry.key, entry);
    }
    const expiredKeys: string[] = [];
    const liveEntries: KVEntry[] = [];
    for (const entry of deduped.values()) {
      if (entry.ttlMs !== undefined && (Number.isNaN(entry.ttlMs) || entry.ttlMs <= 0)) {
        expiredKeys.push(entry.key);
      } else {
        liveEntries.push(entry);
      }
    }
    const sortedLive = liveEntries.length > 1
      ? liveEntries.slice().sort((a, b) => compareKeysDeterministic(a.key, b.key))
      : liveEntries;

    await this.runWithTxConn(async (conn) => {
      const CHUNK_SIZE = 500;
      if (expiredKeys.length > 0) {
        for (let i = 0; i < expiredKeys.length; i += CHUNK_SIZE) {
          const chunk = expiredKeys.slice(i, i + CHUNK_SIZE);
          await conn.query(`DELETE FROM \`${this.table}\` WHERE \`key\` IN (?)`, [chunk]);
        }
      }
      if (sortedLive.length > 0) {
        const { aliasClause, updateClause } = buildUpsertUpdate(
          ["value", "expires_at", "updated_at"],
          this.useRowAlias,
        );
        const UPSERT_CHUNK = 200;
        for (let i = 0; i < sortedLive.length; i += UPSERT_CHUNK) {
          const chunk = sortedLive.slice(i, i + UPSERT_CHUNK);
          const tuples = chunk.map(() => "(?, ?, ?, ?, ?)").join(", ");
          const params: unknown[] = [];
          for (const entry of chunk) {
            const expiresAt = expiresAtFromTtl(entry.ttlMs, now);
            params.push(entry.key, entry.value, expiresAt ?? null, now, now);
          }
          await conn.query(
            `INSERT INTO \`${this.table}\` (\`key\`, \`value\`, \`expires_at\`, \`created_at\`, \`updated_at\`)
             VALUES ${tuples} ${aliasClause}
             ON DUPLICATE KEY UPDATE ${updateClause}`,
            params,
          );
        }
      }
    });
  }

  async deleteMany(keys: string[]): Promise<number> {
    if (keys.length === 0) return 0;
    let total = 0;
    const CHUNK_SIZE = 500;
    for (let i = 0; i < keys.length; i += CHUNK_SIZE) {
      const chunk = keys.slice(i, i + CHUNK_SIZE);
      const [result] = await this.queryable.query<ResultSetHeader>(
        `DELETE FROM \`${this.table}\` WHERE \`key\` IN (?)`,
        [chunk],
      );
      total += result.affectedRows;
    }
    return total;
  }

  async *iterator(prefix?: string): AsyncGenerator<[string, RawEntry]> {
    const CHUNK_SIZE = 500;
    let lastKey: string | undefined = undefined;
    const now = Date.now();

    while (true) {
      const clauses: string[] = ["(`expires_at` IS NULL OR `expires_at` > ?)"];
      const params: unknown[] = [now];
      if (prefix !== undefined) {
        clauses.push("`key` LIKE ? ESCAPE '|'");
        params.push(`${escapeLike(prefix, "|")}%`);
      }
      if (lastKey !== undefined) {
        clauses.push("`key` > ?");
        params.push(lastKey);
      }

      const sql = `SELECT \`key\`, \`value\`, \`expires_at\` FROM \`${this.table}\`
        WHERE ${clauses.join(" AND ")} ORDER BY \`key\` ASC LIMIT ${CHUNK_SIZE}`;
      const [rows] = await this.queryable.query<RowDataPacket[]>(sql, params);
      if (rows.length === 0) break;

      for (const row of rows) {
        const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);
        yield [row.key, { value: row.value, expiresAt }];
        lastKey = row.key;
      }

      if (rows.length < CHUNK_SIZE) break;
    }
  }

  async getByPrefix(prefix: string): Promise<KVEntry[]> {
    const now = Date.now();
    const [rows] = await this.queryable.query<RowDataPacket[]>(
      `SELECT \`key\`, \`value\` FROM \`${this.table}\`
       WHERE \`key\` LIKE ? ESCAPE '|' AND (\`expires_at\` IS NULL OR \`expires_at\` > ?)`,
      [`${escapeLike(prefix, "|")}%`, now],
    );
    return rows.map((r) => ({ key: r.key, value: r.value }));
  }

  async deleteByPrefix(prefix: string): Promise<number> {
    const [result] = await this.queryable.query<ResultSetHeader>(
      `DELETE FROM \`${this.table}\` WHERE \`key\` LIKE ? ESCAPE '|'`,
      [`${escapeLike(prefix, "|")}%`],
    );
    return result.affectedRows;
  }

  async find(
    where: QueryNode,
    options: FindOptions = {},
    keyPrefix?: string,
  ): Promise<KVEntry[]> {
    const compiled = compileWhere(where, this.dialect);
    const clauses = [`(\`expires_at\` IS NULL OR \`expires_at\` > ?)`, `(${compiled.sql})`];
    const params: unknown[] = [Date.now(), ...compiled.params];
    const selectPaths = parseSelectPaths(options.select);
    const valueSelect = selectPaths
      ? `${this.dialect.selectValueExpr(selectPaths)} AS \`_proj\``
      : `\`value\``;

    if (keyPrefix) {
      clauses.push(`\`key\` LIKE ? ESCAPE '|'`);
      params.push(`${escapeLike(keyPrefix, "|")}%`);
    }

    let sql = `SELECT \`key\`, ${valueSelect} FROM \`${this.table}\` WHERE ${clauses.join(" AND ")}`;
    if (options.sort && options.sort.length > 0) {
      sql += ` ORDER BY ${compileOrderBy(options.sort, this.dialect)}`;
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
    return rows.map((r) => ({
      key: r.key,
      value: selectPaths
        ? reconstructProjectedValueJson(r._proj, selectPaths)
        : (r.value as string),
    }));
  }

  async *findCursor(
    where: QueryNode,
    options: FindOptions = {},
    keyPrefix?: string,
  ): AsyncGenerator<KVEntry> {
    const selectPaths = parseSelectPaths(options.select);
    const valueSelect = selectPaths
      ? `${this.dialect.selectValueExpr(selectPaths)} AS \`_proj\``
      : `\`value\``;
    yield* streamSqlCursor<RowDataPacket, KVEntry>({
      dialectName: "mysql",
      dialect: this.dialect,
      selectCols: `\`key\`, ${valueSelect}`,
      tableRef: `\`${this.table}\``,
      pkExpr: "`key`",
      where,
      options,
      prefixFilter: keyPrefix
        ? { columnExpr: "`key`", likePattern: `${escapeLike(keyPrefix, "|")}%` }
        : undefined,
      likeEscapeClause: "ESCAPE '|'",
      quoteIdent: (ident) => `\`${ident}\``,
      queryRows: async (sql, params) => {
        const [rows] = await this.queryable.query<RowDataPacket[]>(sql, params);
        return rows;
      },
      extractPk: (row) => row.key as string,
      mapRow: (row) => ({
        key: row.key as string,
        value: selectPaths
          ? reconstructProjectedValueJson(row._proj, selectPaths)
          : (row.value as string),
      }),
    });
  }

  async count(where: QueryNode, keyPrefix?: string): Promise<number> {
    const compiled = compileWhere(where, this.dialect);
    const clauses = [`(\`expires_at\` IS NULL OR \`expires_at\` > ?)`, `(${compiled.sql})`];
    const params: unknown[] = [Date.now(), ...compiled.params];

    if (keyPrefix) {
      clauses.push(`\`key\` LIKE ? ESCAPE '|'`);
      params.push(`${escapeLike(keyPrefix, "|")}%`);
    }

    const sql = `SELECT COUNT(*) AS count FROM \`${this.table}\` WHERE ${clauses.join(" AND ")}`;
    const [rows] = await this.queryable.query<RowDataPacket[]>(sql, params);
    return Number((rows[0] as { count?: unknown } | undefined)?.count ?? 0);
  }

  async update(key: string, mutate: UpdateMutator): Promise<void> {
    const MAX_INSERT_RACE_ATTEMPTS = 25;
    for (let attempt = 0; attempt < MAX_INSERT_RACE_ATTEMPTS; attempt++) {
      try {
        await this.runWithTxConn(async (conn) => {
          const now = Date.now();
          const [rows] = await conn.query<RowDataPacket[]>(
            `SELECT \`value\`, \`expires_at\` FROM \`${this.table}\` WHERE \`key\` = ? FOR UPDATE`,
            [key],
          );

          let current: RawEntry | undefined;
          const row = rows[0];
          if (row) {
            const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);
            if (expiresAt !== undefined && expiresAt <= now) {
              await conn.query(`DELETE FROM \`${this.table}\` WHERE \`key\` = ?`, [key]);
            } else {
              current = { value: row.value, expiresAt };
            }
          }

          const next = mutate(current);
          if (isImmediateExpiryTtl(next.ttlMs)) {
            if (current !== undefined) {
              await conn.query(`DELETE FROM \`${this.table}\` WHERE \`key\` = ?`, [key]);
            }
            return;
          }
          const nextExpiresAt = expiresAtFromTtl(next.ttlMs, now) ?? null;

          if (current !== undefined) {
            await conn.query(
              `UPDATE \`${this.table}\` SET \`value\` = ?, \`expires_at\` = ?, \`updated_at\` = ? WHERE \`key\` = ?`,
              [next.value, nextExpiresAt, now, key],
            );
            return;
          }

          await conn.query(
            `INSERT INTO \`${this.table}\` (\`key\`, \`value\`, \`expires_at\`, \`created_at\`, \`updated_at\`)
             VALUES (?, ?, ?, ?, ?)`,
            [key, next.value, nextExpiresAt, now, now],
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
        if (isRetryableConflict && !this.txContext.getStore()) {
          if (attempt + 1 < MAX_INSERT_RACE_ATTEMPTS) {
            await new Promise((resolve) => setTimeout(resolve, 1 + Math.floor(Math.random() * 5)));
            continue;
          }
          throw new KvdbConnectionError(
            `update("${key}") exceeded ${MAX_INSERT_RACE_ATTEMPTS} attempts under write contention`,
            { cause: err, detailCode: "WRITE_CONTENTION" },
          );
        }
        throw err;
      }
    }
  }

  async ensureIndex(_jsonPath: string): Promise<void> {
    // Expression indexing fallback handled via in-memory query evaluator.
  }

  async purgeExpired(): Promise<number> {
    return purgeRegisteredSqlTables({
      mainTable: this.table,
      deleteFromTable: async (tableName, now) => {
        const [res] = await this.pool.query<ResultSetHeader>(
          `DELETE FROM \`${tableName}\` WHERE \`expires_at\` IS NOT NULL AND \`expires_at\` <= ?`,
          [now],
        );
        return res.affectedRows;
      },
      listRegisteredTables: async () => {
        const [regRows] = await this.pool.query<RowDataPacket[]>(
          `SELECT \`logical_name\` FROM \`kvdb_schema_registry\``,
        );
        return regRows.map((r) => r.logical_name as string | undefined);
      },
      resolvePhysicalName: (logicalName) => sharedSchemaTableName(logicalName, 36),
      isMissingTable: isTableMissingError,
    });
  }

  async openSchemaTable<Columns extends Record<string, unknown>>(
    name: string,
    schema?: TableSchema<Columns> | MultiKeySchema<Columns>,
  ): Promise<SchemaTableDriver<unknown, Columns> | undefined> {
    const lockName = safeLockName(name);
    const conn = await this.pool.getConnection();
    let lockHeld = false;
    try {
      const [lockRows] = await conn.query<RowDataPacket[]>(
        "SELECT GET_LOCK(?, 10) AS acquired",
        [lockName],
      );
      lockHeld = Number((lockRows[0] as { acquired?: unknown } | undefined)?.acquired ?? 0) === 1;
      if (!lockHeld) {
        throw new KvdbConnectionError(`Timed out waiting for MySQL schema lock "${lockName}"`);
      }

      await conn.query(`
        CREATE TABLE IF NOT EXISTS \`kvdb_schema_registry\` (
          \`logical_name\` VARCHAR(128) PRIMARY KEY,
          \`schema_json\` LONGTEXT NOT NULL
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
      `);

      const [existingRows] = await conn.query<RowDataPacket[]>(
        `SELECT \`schema_json\` FROM \`kvdb_schema_registry\` WHERE \`logical_name\` = ?`,
        [name],
      );
      const existing = existingRows[0];
      const existingSchemaJson = existing
        ? (existing as { schema_json?: string }).schema_json
        : undefined;
      if (existingSchemaJson && schema && !schemasEqual(JSON.parse(existingSchemaJson) as TableSchema, schema)) {
        throw new KvdbConfigError(`Schema conflict for table ${name}`);
      }

      const resolved = (schema ?? (existingSchemaJson ? JSON.parse(existingSchemaJson) : undefined)) as TableSchema<Columns> | undefined;
      if (!resolved) return undefined;
      validateMultiKeySchema(resolved);
      const norm = normalizeTableSchema(resolved);
      const physical = sharedSchemaTableName(name, 36);

      if (!existing) {
        const pkSql = `\`${norm.primaryKey.name}\` ${norm.primaryKey.type === "integer" ? "BIGINT PRIMARY KEY" : "VARCHAR(255) PRIMARY KEY"}`;
        const definitions = Object.entries(norm.keys)
          .map(([column, def]) => `\`${column}\` ${mysqlType(def.type)}${def.nullable === false ? " NOT NULL" : ""}${def.default !== undefined && def.type !== "json" ? ` DEFAULT ${mysqlDefault(def.default)}` : ""}`)
          .join(",\n");

        const tsDefs = norm.timestamps !== false ? ',\n          `created_at` BIGINT NOT NULL,\n          `updated_at` BIGINT NOT NULL' : '';
        const expIdx = sharedSafeIndexName(`idx_${physical}_expires`, 64);
        await conn.query(`
          CREATE TABLE IF NOT EXISTS \`${physical}\` (
            ${pkSql},
            ${definitions}${definitions ? "," : ""}
            \`value\` LONGTEXT NOT NULL,
            \`expires_at\` BIGINT NULL${tsDefs},
            INDEX \`${expIdx}\` (\`expires_at\`)
          ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
        `);

        for (const [column, def] of Object.entries(norm.keys)) {
          if (def.index) {
            const idxOpts = typeof def.index === "object" ? def.index : {};
            const rawIdxName = idxOpts.name ?? `${physical}_${column}_idx`;
            const idxName = sharedSafeIndexName(rawIdxName, 64);
            await this.createIndexIfNotExists(conn, physical, idxName, [column], Boolean(idxOpts.unique));
          }
        }

        for (const index of norm.indexes) {
          const rawIdxName = index.name ?? `${physical}_${index.keys.join("_")}_idx`;
          const idxName = sharedSafeIndexName(rawIdxName, 64);
          await this.createIndexIfNotExists(conn, physical, idxName, index.keys, Boolean(index.unique));
        }

        // Register only after table and all indexes exist so failed DDL never registers an incomplete table.
        await conn.query(
          `INSERT IGNORE INTO \`kvdb_schema_registry\` (\`logical_name\`, \`schema_json\`) VALUES (?, ?)`,
          [name, JSON.stringify(resolved)],
        );
      }

      return new MysqlSchemaTable(this.pool, physical, name, resolved, this.useRowAlias, this.txContext);
    } finally {
      if (lockHeld) {
        await conn.query("SELECT RELEASE_LOCK(?)", [lockName]).catch(() => {});
      }
      conn.release();
    }
  }

  async dropSchemaTable(name: string): Promise<boolean> {
    const physical = sharedSchemaTableName(name, 36);
    const [existingRows] = await this.pool.query<RowDataPacket[]>(
      "SELECT 1 FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ? LIMIT 1",
      [physical],
    );
    const tableExisted = existingRows.length > 0;
    await this.pool.query(`DROP TABLE IF EXISTS \`${physical}\``);
    let registryDeleted = false;
    try {
      const [delRes] = await this.pool.query<ResultSetHeader>(
        `DELETE FROM \`kvdb_schema_registry\` WHERE \`logical_name\` = ?`,
        [name],
      );
      registryDeleted = delRes.affectedRows > 0;
    } catch (err) {
      if (!isTableMissingError(err)) throw err;
    }
    return tableExisted || registryDeleted;
  }

  raw(): Pool {
    return this.pool;
  }

  async close(): Promise<void> {
    if (this.ownsPool) {
      await this.pool.end();
    }
  }

  private async createIndexIfNotExists(
    exec: Pick<Pool, "query">,
    table: string,
    idxName: string,
    columns: string[],
    unique: boolean,
  ): Promise<void> {
    try {
      const colList = columns.map((c) => `\`${c}\``).join(", ");
      await exec.query(
        `CREATE ${unique ? "UNIQUE " : ""}INDEX \`${idxName}\` ON \`${table}\` (${colList})`,
      );
    } catch (err: unknown) {
      const mysqlErr = err as MysqlErrorLike | null | undefined;
      // Ignore if index already exists
      if (mysqlErr?.errno !== 1061 && !String(mysqlErr?.message).includes("Duplicate key name")) {
        throw err;
      }
    }
  }
}

/** MySQL 8.0.20+ supports `AS new_row` row aliases (avoiding Warning 1287 on VALUES()); MariaDB does not. */
function supportsMysqlRowAlias(versionStr: string): boolean {
  if (!versionStr || versionStr.toLowerCase().includes("mariadb")) return false;
  const match = /^(\d+)\.(\d+)\.(\d+)/.exec(versionStr.trim());
  if (!match) return false;
  const major = Number(match[1]);
  const minor = Number(match[2]);
  const patch = Number(match[3]);
  return major > 8 || (major === 8 && (minor > 0 || patch >= 20));
}
