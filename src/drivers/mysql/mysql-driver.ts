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
  UpdateResult,
  SchemaTableDriver,
} from "../types.js";
import type { KVEntry, RawEntry } from "../../cache/types.js";
import type { QueryNode, FindOptions } from "../../query/ast.js";
import { compileWhere, compileOrderBy } from "../../query/compiler.js";
import { parseSelectPaths, reconstructProjectedValueJson } from "../../query/projection.js";
import { MysqlDialect } from "./dialect.js";
import { KvdbConfigError } from "../../core/errors.js";
import type {
  TableSchema,
  MultiKeySchema,
  KeyDefinition,
  TableIndexDefinition,
  MultiKeyIndexDefinition,
} from "../../core/table-schema.js";
import {
  validateTableSchema,
  normalizeTableSchema,
  schemasEqual,
  evolveSchemaAddKey,
  evolveSchemaAddIndex,
} from "../../core/table-schema.js";
import { expiresAtFromTtl } from "../../core/expiry.js";
import { compareKeysDeterministic } from "../../core/batcher.js";
import { serialize, deserialize } from "../../core/serializer.js";
import {
  SQL_IDENTIFIER as IDENTIFIER,
  buildSingleSortKeysetClause,
  escapeSqlLike as escapeLike,
  formatSqlDefault,
  safeIndexName as sharedSafeIndexName,
  schemaTableName as sharedSchemaTableName,
  validateQueryColumns,
} from "../shared/schema-helpers.js";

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

let mysqlModule: any;

async function loadMysql(): Promise<any> {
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

export class MysqlDriverFactory implements DriverFactory {
  readonly provider: ProviderName = "mysql";
  readonly capabilities: DriverCapabilities = {
    nativeTtl: false,
    jsonQuery: "mysql-json",
    managesOwnPool: true,
    supportsTransactions: true,
    supportsPrefixScan: true,
  };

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
        ssl: this.options.poolOptions?.ssl,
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
          INDEX \`idx_${table}_expires\` (\`expires_at\`)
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
  readonly capabilities: DriverCapabilities = {
    nativeTtl: false,
    jsonQuery: "mysql-json",
    managesOwnPool: true,
    supportsTransactions: true,
    supportsPrefixScan: true,
  };
  private readonly dialect = new MysqlDialect("value");
  private readonly txContext = new AsyncLocalStorage<PoolConnection>();
  private savepointSeq = 0;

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
    return this.txContext.getStore() ?? this.pool;
  }

  async transaction<T>(fn: () => Promise<T>): Promise<T> {
    const existing = this.txContext.getStore();
    if (existing) {
      const sp = `kvdb_sp_${++this.savepointSeq}`;
      await existing.query(`SAVEPOINT ${sp}`);
      try {
        const res = await fn();
        await existing.query(`RELEASE SAVEPOINT ${sp}`);
        return res;
      } catch (err) {
        await existing.query(`ROLLBACK TO SAVEPOINT ${sp}`).catch(() => {});
        throw err;
      }
    }
    const conn = await this.pool.getConnection();
    try {
      await conn.beginTransaction();
      const res = await this.txContext.run(conn, fn);
      await conn.commit();
      return res;
    } catch (err) {
      await conn.rollback().catch(() => {});
      throw err;
    } finally {
      conn.release();
    }
  }

  private async runWithTxConn<T>(fn: (conn: PoolConnection) => Promise<T>): Promise<T> {
    const existing = this.txContext.getStore();
    if (existing) {
      const sp = `kvdb_sp_${++this.savepointSeq}`;
      await existing.query(`SAVEPOINT ${sp}`);
      try {
        const res = await fn(existing);
        await existing.query(`RELEASE SAVEPOINT ${sp}`);
        return res;
      } catch (err) {
        await existing.query(`ROLLBACK TO SAVEPOINT ${sp}`).catch(() => {});
        throw err;
      }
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

  async get(key: string): Promise<RawEntry | undefined> {
    const [rows] = await this.queryable.query<RowDataPacket[]>(
      `SELECT \`value\`, \`expires_at\` FROM \`${this.table}\` WHERE \`key\` = ?`,
      [key],
    );
    const row = rows[0];
    if (!row) return undefined;
    const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);
    if (expiresAt !== undefined && expiresAt <= Date.now()) {
      await this.delete(key);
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
    const [rows] = await this.queryable.query<RowDataPacket[]>(
      `SELECT \`key\`, \`value\`, \`expires_at\` FROM \`${this.table}\` WHERE \`key\` IN (?)`,
      [keys],
    );
    const now = Date.now();
    const byKey = new Map<string, RawEntry>();
    for (const row of rows) {
      const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);
      if (expiresAt !== undefined && expiresAt <= now) continue;
      byKey.set(row.key, { value: row.value, expiresAt });
    }
    return keys.map((k) => byKey.get(k));
  }

  async setMany(entries: KVEntry[]): Promise<void> {
    if (entries.length === 0) return;
    const now = Date.now();
    const expiredKeys: string[] = [];
    const liveEntries: KVEntry[] = [];
    for (const entry of entries) {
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
      if (expiredKeys.length > 0) {
        await conn.query(`DELETE FROM \`${this.table}\` WHERE \`key\` IN (?)`, [expiredKeys]);
      }
      if (sortedLive.length > 0) {
        const { aliasClause, updateClause } = buildUpsertUpdate(
          ["value", "expires_at", "updated_at"],
          this.useRowAlias,
        );
        const CHUNK_SIZE = 200;
        for (let i = 0; i < sortedLive.length; i += CHUNK_SIZE) {
          const chunk = sortedLive.slice(i, i + CHUNK_SIZE);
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
    const [result] = await this.queryable.query<ResultSetHeader>(
      `DELETE FROM \`${this.table}\` WHERE \`key\` IN (?)`,
      [keys],
    );
    return result.affectedRows;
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
      const [rows] = await this.pool.query<RowDataPacket[]>(sql, params);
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
    const compiled = compileWhere(where, this.dialect);
    const baseClauses = [`(\`expires_at\` IS NULL OR \`expires_at\` > ?)`, `(${compiled.sql})`];
    const baseParams: unknown[] = [Date.now(), ...compiled.params];
    const selectPaths = parseSelectPaths(options.select);
    const valueSelect = selectPaths
      ? `${this.dialect.selectValueExpr(selectPaths)} AS \`_proj\``
      : `\`value\``;
    if (keyPrefix) {
      baseClauses.push(`\`key\` LIKE ? ESCAPE '|'`);
      baseParams.push(`${escapeLike(keyPrefix, "|")}%`);
    }

    const hasCustomSort = Boolean(options.sort && options.sort.length > 0);
    const batchSize = 500;
    const startOffset = options.offset ?? 0;
    const maxTotal = options.limit ?? Infinity;
    let yielded = 0;

    if (!hasCustomSort) {
      let lastKey: string | undefined;
      let firstBatch = true;
      while (yielded < maxTotal) {
        const fetchSize = Math.min(batchSize, maxTotal - yielded);
        const clauses = [...baseClauses];
        const params = [...baseParams];
        if (lastKey !== undefined) {
          clauses.push("`key` > ?");
          params.push(lastKey);
        }
        let sql = `SELECT \`key\`, ${valueSelect} FROM \`${this.table}\` WHERE ${clauses.join(" AND ")} ORDER BY \`key\` ASC LIMIT ?`;
        params.push(fetchSize);
        if (firstBatch && startOffset > 0) {
          sql += " OFFSET ?";
          params.push(startOffset);
        }
        firstBatch = false;
        const [rows] = await this.queryable.query<RowDataPacket[]>(sql, params);
        if (rows.length === 0) break;
        for (const r of rows) {
          yield {
            key: r.key,
            value: selectPaths
              ? reconstructProjectedValueJson(r._proj, selectPaths)
              : (r.value as string),
          };
          lastKey = r.key;
          yielded++;
        }
        if (rows.length < fetchSize) break;
      }
      return;
    }

    if (options.sort!.length === 1 && startOffset === 0) {
      const spec = options.sort![0]!;
      const sortExpr = this.dialect.scalarAt(spec.path);
      const dirSql = spec.direction === "desc" ? "DESC" : "ASC";
      let hasCursor = false;
      let lastSortVal: unknown;
      let lastKey: string = "";

      while (yielded < maxTotal) {
        const fetchSize = Math.min(batchSize, maxTotal - yielded);
        const clauses = [...baseClauses];
        const params = [...baseParams];
        if (hasCursor) {
          clauses.push(
            buildSingleSortKeysetClause({
              dialect: "mysql",
              sortExpr,
              pkExpr: "`key`",
              direction: spec.direction,
              lastSortVal,
              lastPk: lastKey,
              params,
            }),
          );
        }
        const sql = `SELECT \`key\`, ${valueSelect}, (${sortExpr}) AS \`_sort_val\` FROM \`${this.table}\` WHERE ${clauses.join(" AND ")} ORDER BY (${sortExpr}) ${dirSql}, \`key\` ASC LIMIT ?`;
        params.push(fetchSize);
        const [rows] = await this.queryable.query<RowDataPacket[]>(sql, params);
        if (rows.length === 0) break;
        for (const r of rows) {
          yield {
            key: r.key,
            value: selectPaths
              ? reconstructProjectedValueJson(r._proj, selectPaths)
              : (r.value as string),
          };
          lastSortVal = r._sort_val;
          lastKey = r.key;
          hasCursor = true;
          yielded++;
        }
        if (rows.length < fetchSize) break;
      }
      return;
    }

    const orderBy = compileOrderBy(options.sort!, this.dialect);
    let offset = startOffset;
    while (yielded < maxTotal) {
      const fetchSize = Math.min(batchSize, maxTotal - yielded);
      const sql = `SELECT \`key\`, ${valueSelect} FROM \`${this.table}\` WHERE ${baseClauses.join(" AND ")} ORDER BY ${orderBy} LIMIT ? OFFSET ?`;
      const [rows] = await this.queryable.query<RowDataPacket[]>(sql, [
        ...baseParams,
        fetchSize,
        offset,
      ]);
      if (rows.length === 0) break;
      for (const r of rows) {
        yield {
          key: r.key,
          value: selectPaths
            ? reconstructProjectedValueJson(r._proj, selectPaths)
            : (r.value as string),
        };
        yielded++;
      }
      if (rows.length < fetchSize) break;
      offset += rows.length;
    }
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
    return Number((rows[0] as any)?.count ?? 0);
  }

  async update(key: string, mutate: UpdateMutator): Promise<void> {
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
        if (expiresAt === undefined || expiresAt > now) {
          current = { value: row.value, expiresAt };
        }
      }

      const next = mutate(current);
      const nextExpiresAt = expiresAtFromTtl(next.ttlMs, now);
      const { aliasClause, updateClause } = buildUpsertUpdate(
        ["value", "expires_at", "updated_at"],
        this.useRowAlias,
      );

      await conn.query(
        `INSERT INTO \`${this.table}\` (\`key\`, \`value\`, \`expires_at\`, \`created_at\`, \`updated_at\`)
         VALUES (?, ?, ?, ?, ?) ${aliasClause}
         ON DUPLICATE KEY UPDATE ${updateClause}`,
        [key, next.value, nextExpiresAt ?? null, now, now],
      );
    });
  }

  async ensureIndex(_jsonPath: string): Promise<void> {
    // Expression indexing fallback handled via in-memory query evaluator.
  }

  async purgeExpired(): Promise<number> {
    const now = Date.now();
    const [result] = await this.pool.query<ResultSetHeader>(
      `DELETE FROM \`${this.table}\` WHERE \`expires_at\` IS NOT NULL AND \`expires_at\` <= ?`,
      [now],
    );
    let total = result.affectedRows;

    try {
      const [regRows] = await this.pool.query<RowDataPacket[]>(
        `SELECT \`logical_name\` FROM \`kvdb_schema_registry\``,
      );
      for (const r of regRows) {
        const logicalName = r.logical_name as string | undefined;
        if (!logicalName) continue;
        const phys = schemaTableName(logicalName);
        try {
          const [res] = await this.pool.query<ResultSetHeader>(
            `DELETE FROM \`${phys}\` WHERE \`expires_at\` IS NOT NULL AND \`expires_at\` <= ?`,
            [now],
          );
          total += res.affectedRows;
        } catch {
          // Ignore if table was dropped
        }
      }
    } catch {
      // Registry table may not exist yet
    }

    return total;
  }

  async openSchemaTable<Columns extends Record<string, unknown>>(
    name: string,
    schema?: TableSchema<Columns> | MultiKeySchema<Columns>,
  ): Promise<SchemaTableDriver<unknown, Columns> | undefined> {
    const lockName = `kvdb_schema_${name}`.slice(0, 64);
    const conn = await this.pool.getConnection();
    let lockHeld = false;
    try {
      const [lockRows] = await conn.query<RowDataPacket[]>(
        "SELECT GET_LOCK(?, 10) AS acquired",
        [lockName],
      );
      lockHeld = Number((lockRows[0] as any)?.acquired ?? 0) === 1;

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
      const existingSchemaJson = existing ? (existing as Record<string, any>).schema_json : undefined;
      if (existingSchemaJson && schema && !schemasEqual(JSON.parse(existingSchemaJson) as TableSchema, schema)) {
        throw new KvdbConfigError(`Schema conflict for table ${name}`);
      }

      const resolved = (schema ?? (existingSchemaJson ? JSON.parse(existingSchemaJson) : undefined)) as TableSchema<Columns> | undefined;
      if (!resolved) return undefined;
      validateTableSchema(resolved);
      const norm = normalizeTableSchema(resolved);
      const physical = schemaTableName(name);

      if (!existing) {
        const pkSql = `\`${norm.primaryKey.name}\` ${norm.primaryKey.type === "integer" ? "BIGINT PRIMARY KEY" : "VARCHAR(255) PRIMARY KEY"}`;
        const definitions = Object.entries(norm.keys)
          .map(([column, def]) => `\`${column}\` ${mysqlType(def.type)}${def.nullable === false ? " NOT NULL" : ""}${def.default !== undefined ? ` DEFAULT ${mysqlDefault(def.default)}` : ""}`)
          .join(",\n");

        const tsDefs = norm.timestamps !== false ? ',\n          `created_at` BIGINT NOT NULL,\n          `updated_at` BIGINT NOT NULL' : '';
        const expIdx = safeIndexName(`idx_${physical}_expires`);
        await conn.query(`
          CREATE TABLE IF NOT EXISTS \`${physical}\` (
            ${pkSql},
            ${definitions}${definitions ? "," : ""}
            \`value\` LONGTEXT NOT NULL,
            \`expires_at\` BIGINT NULL${tsDefs},
            INDEX \`${expIdx}\` (\`expires_at\`)
          ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
        `);

        await conn.query(
          `INSERT IGNORE INTO \`kvdb_schema_registry\` (\`logical_name\`, \`schema_json\`) VALUES (?, ?)`,
          [name, JSON.stringify(resolved)],
        );

        for (const [column, def] of Object.entries(norm.keys)) {
          if (def.index) {
            const idxOpts = typeof def.index === "object" ? def.index : {};
            const rawIdxName = idxOpts.name ?? `${physical}_${column}_idx`;
            const idxName = safeIndexName(rawIdxName);
            await this.createIndexIfNotExists(physical, idxName, [column], Boolean(idxOpts.unique));
          }
        }

        for (const index of norm.indexes) {
          const rawIdxName = index.name ?? `${physical}_${index.keys.join("_")}_idx`;
          const idxName = safeIndexName(rawIdxName);
          await this.createIndexIfNotExists(physical, idxName, index.keys, Boolean(index.unique));
        }
      }

      return new MysqlSchemaTable(this.pool, physical, name, resolved, this.useRowAlias, this.txContext);
    } finally {
      if (lockHeld) {
        await conn.query("SELECT RELEASE_LOCK(?)", [lockName]).catch(() => {});
      }
      conn.release();
    }
  }

  async dropSchemaTable(name: string): Promise<void> {
    const physical = schemaTableName(name);
    await this.pool.query(`DROP TABLE IF EXISTS \`${physical}\``);
    try {
      await this.pool.query(`DELETE FROM \`kvdb_schema_registry\` WHERE \`logical_name\` = ?`, [name]);
    } catch {
      // Ignore
    }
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
    table: string,
    idxName: string,
    columns: string[],
    unique: boolean,
  ): Promise<void> {
    try {
      const colList = columns.map((c) => `\`${c}\``).join(", ");
      await this.pool.query(
        `CREATE ${unique ? "UNIQUE " : ""}INDEX \`${idxName}\` ON \`${table}\` (${colList})`,
      );
    } catch (err: any) {
      // Ignore if index already exists
      if (!String(err?.message).includes("Duplicate key name")) {
        throw err;
      }
    }
  }
}

class MysqlSchemaTable<Columns extends Record<string, unknown>>
  implements SchemaTableDriver<unknown, Columns>
{
  schema: TableSchema<Columns>;
  private savepointSeq = 0;

  constructor(
    private readonly pool: Pool,
    private readonly table: string,
    private readonly logicalName: string,
    schema: TableSchema<Columns>,
    private readonly useRowAlias: boolean = false,
    private readonly txContext?: AsyncLocalStorage<PoolConnection>,
  ) {
    this.schema = schema;
  }

  private get queryable(): Pick<Pool, "query"> {
    return this.txContext?.getStore() ?? this.pool;
  }

  private async runWithTxConn<T>(fn: (conn: PoolConnection) => Promise<T>): Promise<T> {
    const existing = this.txContext?.getStore();
    if (existing) {
      const sp = `kvdb_ssp_${++this.savepointSeq}`;
      await existing.query(`SAVEPOINT ${sp}`);
      try {
        const res = await fn(existing);
        await existing.query(`RELEASE SAVEPOINT ${sp}`);
        return res;
      } catch (err) {
        await existing.query(`ROLLBACK TO SAVEPOINT ${sp}`).catch(() => {});
        throw err;
      }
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
    return (this.schema.keys ?? this.schema.columns ?? {}) as Record<string, KeyDefinition>;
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
    const { aliasClause, updateClause } = buildUpsertUpdate(updateCols, this.useRowAlias);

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
    const sortedItems = items.length > 1
      ? items.slice().sort((a, b) => compareKeysDeterministic(a.key, b.key))
      : items;
    await this.runWithTxConn(async (conn) => {
      const pk = this.pkName;
      const now = Date.now();
      const cols = Object.keys(this.secondaryKeys);
      const colNames = [pk, ...cols, "value", "expires_at"];
      if (this.hasTimestamps) colNames.push("created_at", "updated_at");
      const tuplePlaceholders = `(${colNames.map(() => "?").join(", ")})`;
      const updateCols = [...cols, "value", "expires_at"];
      if (this.hasTimestamps) updateCols.push("updated_at");
      const { aliasClause, updateClause } = buildUpsertUpdate(updateCols, this.useRowAlias);

      const CHUNK_SIZE = 200;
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

  async getRecord(
    key: string | number,
  ): Promise<
    | {
        key: string | number;
        value: string;
        columns: Record<string, unknown>;
        expiresAt?: number;
      }
    | undefined
  > {
    const pk = this.pkName;
    const [rows] = await this.queryable.query<RowDataPacket[]>(
      `SELECT * FROM \`${this.table}\` WHERE \`${pk}\` = ?`,
      [key],
    );
    const row = rows[0];
    if (!row) return undefined;
    const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);
    if (expiresAt !== undefined && expiresAt <= Date.now()) {
      await this.delete(key);
      return undefined;
    }

    return {
      key: this.parsePk(row[pk]),
      value: row.value,
      columns: this.parseColumns(row as Record<string, unknown>),
      expiresAt,
    };
  }

  async getRecordByKey(
    keyName: string,
    keyValue: unknown,
  ): Promise<
    | {
        key: string | number;
        value: string;
        columns: Record<string, unknown>;
        expiresAt?: number;
      }
    | undefined
  > {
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
    const [result] = await this.queryable.query<ResultSetHeader>(
      `DELETE FROM \`${this.table}\` WHERE \`${pk}\` IN (?)`,
      [keys],
    );
    return result.affectedRows;
  }

  async clear(): Promise<void> {
    await this.queryable.query(`DELETE FROM \`${this.table}\``);
  }

  async find(
    where: QueryNode,
    options: FindOptions = {},
  ): Promise<
    Array<{
      key: string | number;
      value: string;
      columns: Record<string, unknown>;
    }>
  > {
    validateQueryColumns(where, this.schema);
    const dialect = new MysqlDialect("value");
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
    const dialect = new MysqlDialect("value");
    const compiled = compileWhere(where, dialect);
    const pk = this.pkName;
    const baseParams: unknown[] = [Date.now(), ...compiled.params];
    const baseWhere = `(\`expires_at\` IS NULL OR \`expires_at\` > ?) AND (${compiled.sql})`;
    const selectPaths = parseSelectPaths(options.select);
    const selectCols = selectPaths
      ? [
          `\`${pk}\``,
          ...Object.keys(this.secondaryKeys).map((c) => `\`${c}\``),
          `${dialect.selectValueExpr(selectPaths, "value")} AS \`_proj\``,
        ].join(", ")
      : "*";

    const hasCustomSort = Boolean(options.sort && options.sort.length > 0);
    const batchSize = 500;
    const startOffset = options.offset ?? 0;
    const maxTotal = options.limit ?? Infinity;
    let yielded = 0;

    if (!hasCustomSort) {
      let lastKey: string | number | undefined;
      let firstBatch = true;
      while (yielded < maxTotal) {
        const fetchSize = Math.min(batchSize, maxTotal - yielded);
        const params = [...baseParams];
        let sql = `SELECT ${selectCols} FROM \`${this.table}\` WHERE ${baseWhere}`;
        if (lastKey !== undefined) {
          sql += ` AND \`${pk}\` > ?`;
          params.push(lastKey);
        }
        sql += ` ORDER BY \`${pk}\` ASC LIMIT ?`;
        params.push(fetchSize);
        if (firstBatch && startOffset > 0) {
          sql += ` OFFSET ?`;
          params.push(startOffset);
        }
        firstBatch = false;
        const [rows] = await this.queryable.query<RowDataPacket[]>(sql, params);
        if (rows.length === 0) break;
        for (const row of rows) {
          const parsedKey = this.parsePk(row[pk]);
          yield {
            key: parsedKey,
            value: selectPaths
              ? reconstructProjectedValueJson(row._proj, selectPaths)
              : (row.value as string),
            columns: this.parseColumns(row as Record<string, unknown>),
          };
          lastKey = parsedKey;
          yielded++;
        }
        if (rows.length < fetchSize) break;
      }
      return;
    }

    if (options.sort!.length === 1 && startOffset === 0) {
      const spec = options.sort![0]!;
      const sortExpr = dialect.scalarAt(spec.path);
      const dirSql = spec.direction === "desc" ? "DESC" : "ASC";
      let hasCursor = false;
      let lastSortVal: unknown;
      let lastKey: string | number = "";

      while (yielded < maxTotal) {
        const fetchSize = Math.min(batchSize, maxTotal - yielded);
        const params = [...baseParams];
        let sql = `SELECT ${selectCols}, (${sortExpr}) AS \`_sort_val\` FROM \`${this.table}\` WHERE ${baseWhere}`;
        if (hasCursor) {
          sql += ` AND ${buildSingleSortKeysetClause({
            dialect: "mysql",
            sortExpr,
            pkExpr: `\`${pk}\``,
            direction: spec.direction,
            lastSortVal,
            lastPk: lastKey,
            params,
          })}`;
        }
        sql += ` ORDER BY (${sortExpr}) ${dirSql}, \`${pk}\` ASC LIMIT ?`;
        params.push(fetchSize);
        const [rows] = await this.queryable.query<RowDataPacket[]>(sql, params);
        if (rows.length === 0) break;
        for (const row of rows) {
          const parsedKey = this.parsePk(row[pk]);
          yield {
            key: parsedKey,
            value: selectPaths
              ? reconstructProjectedValueJson(row._proj, selectPaths)
              : (row.value as string),
            columns: this.parseColumns(row as Record<string, unknown>),
          };
          lastSortVal = row._sort_val;
          lastKey = parsedKey;
          hasCursor = true;
          yielded++;
        }
        if (rows.length < fetchSize) break;
      }
      return;
    }

    const orderBy = compileOrderBy(options.sort!, dialect);
    let offset = startOffset;
    while (yielded < maxTotal) {
      const fetchSize = Math.min(batchSize, maxTotal - yielded);
      const sql = `SELECT ${selectCols} FROM \`${this.table}\` WHERE ${baseWhere} ORDER BY ${orderBy} LIMIT ? OFFSET ?`;
      const [rows] = await this.queryable.query<RowDataPacket[]>(sql, [
        ...baseParams,
        fetchSize,
        offset,
      ]);
      if (rows.length === 0) break;
      for (const row of rows) {
        yield {
          key: this.parsePk(row[pk]),
          value: selectPaths
            ? reconstructProjectedValueJson(row._proj, selectPaths)
            : (row.value as string),
          columns: this.parseColumns(row as Record<string, unknown>),
        };
        yielded++;
      }
      if (rows.length < fetchSize) break;
      offset += rows.length;
    }
  }

  async count(where: QueryNode): Promise<number> {
    validateQueryColumns(where, this.schema);
    const dialect = new MysqlDialect("value");
    const compiled = compileWhere(where, dialect);
    const params: unknown[] = [Date.now(), ...compiled.params];

    const sql = `SELECT COUNT(*) AS count FROM \`${this.table}\` WHERE (\`expires_at\` IS NULL OR \`expires_at\` > ?) AND (${compiled.sql})`;
    const [rows] = await this.queryable.query<RowDataPacket[]>(sql, params);
    return Number((rows[0] as any)?.count ?? 0);
  }

  async updateRecord(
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
  ): Promise<void> {
    const pk = this.pkName;
    await this.runWithTxConn(async (conn) => {
      const now = Date.now();
      const [rows] = await conn.query<RowDataPacket[]>(
        `SELECT * FROM \`${this.table}\` WHERE \`${pk}\` = ? FOR UPDATE`,
        [key],
      );

      let current:
        | {
            key: string | number;
            value: string;
            columns: Record<string, unknown>;
            expiresAt?: number;
          }
        | undefined;

      const row = rows[0];
      if (row) {
        const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);
        if (expiresAt === undefined || expiresAt > now) {
          current = {
            key: this.parsePk(row[pk]),
            value: row.value as string,
            columns: this.parseColumns(row as Record<string, unknown>),
            expiresAt,
          };
        }
      }

      const next = mutate(current);
      const nextExpiresAt = expiresAtFromTtl(next.ttlMs, now);
      const cols = next.columns !== undefined
        ? { ...(current ? current.columns : {}), ...next.columns }
        : (current ? current.columns : {});

      const keyCols = Object.keys(this.secondaryKeys);
      const colNames = [pk, ...keyCols, "value", "expires_at"];
      if (this.hasTimestamps) colNames.push("created_at", "updated_at");
      const placeholders = colNames.map(() => "?").join(", ");

      const values = [
        key,
        ...keyCols.map((name) => this.serializeColumnValue(name, cols[name])),
        next.value,
        nextExpiresAt ?? null,
      ];
      if (this.hasTimestamps) {
        values.push(now, now);
      }

      const updateCols = [...keyCols, "value", "expires_at"];
      if (this.hasTimestamps) updateCols.push("updated_at");
      const { aliasClause, updateClause } = buildUpsertUpdate(updateCols, this.useRowAlias);

      await conn.query(
        `INSERT INTO \`${this.table}\` (${colNames.map((c) => `\`${c}\``).join(", ")})
         VALUES (${placeholders}) ${aliasClause}
         ON DUPLICATE KEY UPDATE ${updateClause}`,
        values,
      );
    });
  }

  async addKey(name: string, definition: KeyDefinition): Promise<void> {
    const evolved = evolveSchemaAddKey(this.schema, name, definition);
    if (schemasEqual(this.schema, evolved)) return;

    const colSql = `\`${name}\` ${mysqlType(definition.type)}${definition.nullable === false ? " NOT NULL" : ""}${definition.default !== undefined ? ` DEFAULT ${mysqlDefault(definition.default)}` : ""}`;
    await this.pool.query(`ALTER TABLE \`${this.table}\` ADD COLUMN ${colSql}`);

    if (definition.index) {
      const idxOpts = typeof definition.index === "object" ? definition.index : {};
      const rawIdxName = idxOpts.name ?? `${this.table}_${name}_idx`;
      if (!IDENTIFIER.test(rawIdxName)) {
        throw new KvdbConfigError(`Invalid index name: ${JSON.stringify(rawIdxName)}`);
      }
      const idxName = safeIndexName(rawIdxName);
      await this.pool.query(
        `CREATE ${idxOpts.unique ? "UNIQUE " : ""}INDEX \`${idxName}\` ON \`${this.table}\` (\`${name}\`)`,
      );
    }

    this.schema = evolved as unknown as TableSchema<Columns>;
    await this.pool.query(
      `UPDATE \`kvdb_schema_registry\` SET \`schema_json\` = ? WHERE \`logical_name\` = ?`,
      [JSON.stringify(this.schema), this.logicalName],
    );
  }

  async addIndex(definition: TableIndexDefinition | MultiKeyIndexDefinition): Promise<void> {
    const evolved = evolveSchemaAddIndex(this.schema, definition);
    if (schemasEqual(this.schema, evolved)) return;

    const cols = definition.keys ?? definition.columns ?? [];
    const rawIdxName = definition.name ?? `${this.table}_${cols.join("_")}_idx`;
    if (!IDENTIFIER.test(rawIdxName)) {
      throw new KvdbConfigError(`Invalid index name: ${JSON.stringify(rawIdxName)}`);
    }
    const idxName = safeIndexName(rawIdxName);
    await this.pool.query(
      `CREATE ${definition.unique ? "UNIQUE " : ""}INDEX \`${idxName}\` ON \`${this.table}\` (${cols.map((c) => `\`${c}\``).join(", ")})`,
    );

    this.schema = evolved as unknown as TableSchema<Columns>;
    await this.pool.query(
      `UPDATE \`kvdb_schema_registry\` SET \`schema_json\` = ? WHERE \`logical_name\` = ?`,
      [JSON.stringify(this.schema), this.logicalName],
    );
  }

  private parsePk(val: unknown): string | number {
    const pkType = this.schema.primaryKey?.type ?? "string";
    return pkType === "integer" ? Number(val) : String(val);
  }

  private serializeColumnValue(name: string, val: unknown): unknown {
    const def = this.secondaryKeys[name];
    if (!def) return val ?? null;
    const finalVal = val === undefined ? (def.default ?? null) : val;
    if (finalVal === null) return null;
    if (def.type === "json" && typeof finalVal !== "string") {
      return serialize(finalVal as any);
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
        columns[name] = raw === null ? null : (definition.default ?? null);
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

function schemaTableName(name: string): string {
  return sharedSchemaTableName(name, 36);
}

function safeIndexName(raw: string): string {
  return sharedSafeIndexName(raw, 64);
}

function mysqlType(type: string): string {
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

function mysqlDefault(value: unknown): string {
  return formatSqlDefault(value, { escapeBackslash: true });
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

function buildUpsertUpdate(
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
