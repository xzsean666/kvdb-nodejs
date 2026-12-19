// PostgreSQL driver — node-postgres (pg) backend (docs/ARCHITECTURE.md §3).
//
// Reuses the shared SQL compiler with a jsonb dialect — adding this backend is
// "one visitor", which is the payoff of KD-2. The value is stored as TEXT
// (canonical JSON) for exact round-trips and cast to jsonb for querying.
//
// Connection pooling belongs to pg, not to us (KD-6): we pass the connection
// string straight through to a pg Pool and never reimplement pooling. pg is an
// optional peer dependency, imported lazily in connect().

import { AsyncLocalStorage } from "node:async_hooks";
import type { Pool, PoolClient } from "pg";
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
import { parsePath } from "../../query/parser.js";
import { parseSelectPaths, reconstructProjectedValueJson } from "../../query/projection.js";
import { PostgresDialect } from "./dialect.js";
import { expiresAtFromTtl } from "../../core/expiry.js";
import { KvdbConfigError, KvdbConnectionError } from "../../core/errors.js";
import { compareKeysDeterministic } from "../../core/batcher.js";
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
  SQL_IDENTIFIER as IDENTIFIER,
  buildSingleSortKeysetClause,
  escapeSqlLike as escapeLike,
  safeIndexName,
  schemaTableName,
} from "../shared/schema-helpers.js";
import { PostgresSchemaTable, pgType, pgDefault } from "./postgres-schema-table.js";


const PROVIDER: ProviderName = "postgres";

const KEY_ARRAY_CHUNK_SIZE = 5000;

function isMissingRelationError(err: unknown): boolean {
  return typeof err === "object" && err !== null && (err as { code?: unknown }).code === "42P01";
}

const CAPABILITIES: DriverCapabilities = {
  nativeTtl: false,
  jsonQuery: "pg-jsonb",
  managesOwnPool: true,
  supportsTransactions: true,
  supportsPrefixScan: true,
};

export interface PostgresDriverOptions {
  /** PostgreSQL connection string. */
  url: string;
  /** Physical table name. Defaults to "kvdb_kv". */
  table?: string;
  /**
   * JSON value paths to index when the table is created (e.g. ["profile.age"]).
   * Default: none — only the `key` primary key and the internal expires_at /
   * key-prefix indexes exist, so writes pay no JSON-index cost unless you opt in.
   */
  indexes?: string[];
  /** Optional node-postgres Pool configuration options (max, idleTimeoutMillis, ssl, etc.). */
  poolOptions?: Record<string, unknown>;
}

export class PostgresDriverFactory implements DriverFactory {
  readonly provider = PROVIDER;
  readonly capabilities = CAPABILITIES;

  constructor(private readonly options: PostgresDriverOptions) {
    if (!options.url) throw new KvdbConfigError("PostgreSQL driver requires a `url`.");
    if (options.table !== undefined && !IDENTIFIER.test(options.table)) {
      throw new KvdbConfigError(`Invalid table name: ${JSON.stringify(options.table)}`);
    }
  }

  async connect(): Promise<Driver> {
    let PoolCtor: typeof Pool;
    try {
      PoolCtor = (await import("pg")).default.Pool;
    } catch (cause) {
      throw new KvdbConnectionError(
        'The "pg" package is required for the PostgreSQL driver. Install it with `pnpm add pg`.',
        { cause },
      );
    }
    const pool = new PoolCtor({ connectionString: this.options.url, ...this.options.poolOptions });
    pool.on("error", () => {
      // Suppress unhandled error event on idle client to prevent Node.js process exit.
      // node-postgres will automatically discard the faulted client and reconnect as needed.
    });
    try {
      const table = this.options.table ?? "kvdb_kv";
      await pool.query(`
        CREATE TABLE IF NOT EXISTS "${table}" (
          "key"        text PRIMARY KEY,
          "value"      text NOT NULL,
          "expires_at" bigint,
          "created_at" bigint NOT NULL,
          "updated_at" bigint NOT NULL
        );
        CREATE INDEX IF NOT EXISTS "${safeIndexName(`${table}_expires_at`)}" ON "${table}" ("expires_at");
        -- text_pattern_ops so prefix/namespace scans (key LIKE 'ns:%') use an
        -- index: the default PK btree is unusable for LIKE under non-C collations
        -- (e.g. en_US.UTF-8). See docs — verified via EXPLAIN against real PG.
        CREATE INDEX IF NOT EXISTS "${safeIndexName(`${table}_key_prefix`)}" ON "${table}" ("key" text_pattern_ops);
      `);
      const driver = new PostgresDriver(pool, table);
      for (const path of this.options.indexes ?? []) await driver.ensureIndex(path);
      return driver;
    } catch (err) {
      await pool.end().catch(() => {});
      throw err;
    }
  }
}

export class PostgresDriver implements Driver {

  readonly provider = PROVIDER;
  readonly capabilities = CAPABILITIES;
  private readonly dialect = new PostgresDialect("value");
  private readonly txContext = new AsyncLocalStorage<PoolClient>();
  private readonly nestedTxChains = new WeakMap<PoolClient, Promise<void>>();
  private savepointSeq = 0;

  constructor(
    private readonly pool: Pool,
    private readonly table: string,
  ) {
    if (!IDENTIFIER.test(table)) {
      throw new KvdbConfigError(`Invalid PostgreSQL table name: ${JSON.stringify(table)}`);
    }
  }

  private get queryable(): Pick<Pool, "query"> {
    return this.txContext.getStore() ?? this.pool;
  }

  private async withSavepoint<T>(client: PoolClient, fn: () => Promise<T>): Promise<T> {
    const sp = `kvdb_sp_${++this.savepointSeq}`;
    await client.query(`SAVEPOINT ${sp}`);
    try {
      const res = await fn();
      await client.query(`RELEASE SAVEPOINT ${sp}`);
      return res;
    } catch (err) {
      await client.query(`ROLLBACK TO SAVEPOINT ${sp}`).catch(() => {});
      await client.query(`RELEASE SAVEPOINT ${sp}`).catch(() => {});
      throw err;
    }
  }

  private async runInTransaction<T>(
    fn: (client: PoolClient) => Promise<T>,
    bindContext: boolean,
  ): Promise<T> {
    const existing = this.txContext.getStore();
    if (existing) {
      const runNested = () => this.withSavepoint(existing, () => fn(existing));
      const prevChain = this.nestedTxChains.get(existing) ?? Promise.resolve();
      const nextChain = prevChain.then(runNested, runNested);
      this.nestedTxChains.set(
        existing,
        nextChain.then(
          () => undefined,
          () => undefined,
        ),
      );
      return nextChain;
    }
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const res = bindContext
        ? await this.txContext.run(client, () => fn(client))
        : await fn(client);
      await client.query("COMMIT");
      return res;
    } catch (err) {
      await client.query("ROLLBACK").catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  }

  async transaction<T>(fn: () => Promise<T>): Promise<T> {
    return this.runInTransaction(() => fn(), true);
  }

  private async runWithTxClient<T>(fn: (client: PoolClient) => Promise<T>): Promise<T> {
    return this.runInTransaction(fn, false);
  }

  async get(key: string): Promise<RawEntry | undefined> {
    const result = await this.queryable.query<{ value: string; expires_at: string | null }>(
      `SELECT "value", "expires_at" FROM "${this.table}" WHERE "key" = $1`,
      [key],
    );
    const row = result.rows[0];
    if (row === undefined) return undefined;
    const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);
    const now = Date.now();
    if (expiresAt !== undefined && expiresAt <= now) {
      await this.queryable.query(
        `DELETE FROM "${this.table}" WHERE "key" = $1 AND "expires_at" IS NOT NULL AND "expires_at" <= $2`,
        [key, now],
      );
      return undefined;
    }
    return { value: row.value, expiresAt };
  }

  async set(key: string, value: string, ttlMs?: number): Promise<void> {
    if (ttlMs !== undefined && (Number.isNaN(ttlMs) || ttlMs <= 0)) {
      await this.delete(key);
      return;
    }
    const now = Date.now();
    await this.queryable.query(
      `INSERT INTO "${this.table}" ("key", "value", "expires_at", "created_at", "updated_at")
       VALUES ($1, $2, $3, $4, $4)
       ON CONFLICT ("key") DO UPDATE SET
         "value" = excluded."value", "expires_at" = excluded."expires_at", "updated_at" = excluded."updated_at"`,
      [key, value, expiresAtFromTtl(ttlMs, now) ?? null, now],
    );
  }

  async delete(key: string): Promise<boolean> {
    const result = await this.queryable.query(`DELETE FROM "${this.table}" WHERE "key" = $1`, [key]);
    return (result.rowCount ?? 0) > 0;
  }

  async update(key: string, mutate: UpdateMutator): Promise<void> {
    const MAX_INSERT_RACE_ATTEMPTS = 25;
    for (let attempt = 0; attempt < MAX_INSERT_RACE_ATTEMPTS; attempt++) {
      const done = await this.runWithTxClient(async (client) => {
        // FOR UPDATE locks the row for the txn, so a concurrent updater blocks here
        // until we COMMIT — they then read our write instead of clobbering it.
        const result = await client.query<{ value: string; expires_at: string | null }>(
          `SELECT "value", "expires_at" FROM "${this.table}" WHERE "key" = $1 FOR UPDATE`,
          [key],
        );
        const now = Date.now();
        let current: RawEntry | undefined;
        const row = result.rows[0];
        if (row !== undefined) {
          const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);
          if (expiresAt !== undefined && expiresAt <= now) {
            await client.query(`DELETE FROM "${this.table}" WHERE "key" = $1`, [key]);
          } else {
            current = { value: row.value, expiresAt };
          }
        }
        const next = mutate(current);
        const nextExpiresAt = expiresAtFromTtl(next.ttlMs, now) ?? null;

        if (current !== undefined) {
          await client.query(
            `UPDATE "${this.table}" SET "value" = $2, "expires_at" = $3, "updated_at" = $4 WHERE "key" = $1`,
            [key, next.value, nextExpiresAt, now],
          );
          return true;
        }

        const insertRes = await client.query(
          `INSERT INTO "${this.table}" ("key", "value", "expires_at", "created_at", "updated_at")
           VALUES ($1, $2, $3, $4, $4)
           ON CONFLICT ("key") DO NOTHING`,
          [key, next.value, nextExpiresAt, now],
        );
        return (insertRes.rowCount ?? 0) > 0;
      });
      if (done) return;
    }
    throw new KvdbConnectionError(`update("${key}") exceeded ${MAX_INSERT_RACE_ATTEMPTS} insert contention retries`);
  }

  async has(key: string): Promise<boolean> {
    return (await this.get(key)) !== undefined;
  }

  async clear(): Promise<void> {
    await this.queryable.query(`DELETE FROM "${this.table}"`);
  }

  async getMany(keys: string[]): Promise<(RawEntry | undefined)[]> {
    if (keys.length === 0) return [];
    const now = Date.now();
    const byKey = new Map<string, RawEntry>();
    for (let i = 0; i < keys.length; i += KEY_ARRAY_CHUNK_SIZE) {
      const chunk = keys.slice(i, i + KEY_ARRAY_CHUNK_SIZE);
      const result = await this.queryable.query<{ key: string; value: string; expires_at: string | null }>(
        `SELECT "key", "value", "expires_at" FROM "${this.table}" WHERE "key" = ANY($1)`,
        [chunk],
      );
      for (const row of result.rows) {
        const expiresAt = row.expires_at === null ? undefined : Number(row.expires_at);
        if (expiresAt !== undefined && expiresAt <= now) continue;
        byKey.set(row.key, { value: row.value, expiresAt });
      }
    }
    return keys.map((key) => byKey.get(key));
  }

  async setMany(entries: KVEntry[]): Promise<void> {
    if (entries.length === 0) return;
    // Deduplicate by key (last write wins) to avoid Postgres 21000 ON CONFLICT error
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
    const sortedEntries = liveEntries.length > 1
      ? liveEntries.sort((a, b) => compareKeysDeterministic(a.key, b.key))
      : liveEntries;
    await this.runWithTxClient(async (client) => {
      if (expiredKeys.length > 0) {
        for (let i = 0; i < expiredKeys.length; i += KEY_ARRAY_CHUNK_SIZE) {
          const chunk = expiredKeys.slice(i, i + KEY_ARRAY_CHUNK_SIZE);
          await client.query(`DELETE FROM "${this.table}" WHERE "key" = ANY($1)`, [chunk]);
        }
      }
      if (sortedEntries.length === 0) return;
      const now = Date.now();
      const CHUNK_SIZE = 200;
      for (let i = 0; i < sortedEntries.length; i += CHUNK_SIZE) {
        const chunk = sortedEntries.slice(i, i + CHUNK_SIZE);
        const params: unknown[] = [];
        const valueTuples: string[] = [];

        for (const entry of chunk) {
          const kIdx = params.push(entry.key);
          const vIdx = params.push(entry.value);
          const expIdx = params.push(expiresAtFromTtl(entry.ttlMs, now) ?? null);
          const nowIdx = params.push(now);
          valueTuples.push(`($${kIdx}, $${vIdx}, $${expIdx}, $${nowIdx}, $${nowIdx})`);
        }

        const sql = `INSERT INTO "${this.table}" ("key", "value", "expires_at", "created_at", "updated_at")
          VALUES ${valueTuples.join(",\n")}
          ON CONFLICT ("key") DO UPDATE SET
            "value" = excluded."value",
            "expires_at" = excluded."expires_at",
            "updated_at" = excluded."updated_at"`;

        await client.query(sql, params);
      }
    });
  }

  async deleteMany(keys: string[]): Promise<number> {
    if (keys.length === 0) return 0;
    let total = 0;
    for (let i = 0; i < keys.length; i += KEY_ARRAY_CHUNK_SIZE) {
      const chunk = keys.slice(i, i + KEY_ARRAY_CHUNK_SIZE);
      const result = await this.queryable.query(`DELETE FROM "${this.table}" WHERE "key" = ANY($1)`, [chunk]);
      total += result.rowCount ?? 0;
    }
    return total;
  }

  async *iterator(prefix?: string): AsyncGenerator<[string, RawEntry]> {
    const CHUNK_SIZE = 500;
    let lastKey: string | undefined = undefined;
    const now = Date.now();

    while (true) {
      const params: unknown[] = [now];
      const clauses: string[] = ['("expires_at" IS NULL OR "expires_at" > $1)'];

      if (prefix !== undefined) {
        params.push(`${escapeLike(prefix, "|")}%`);
        clauses.push(`"key" LIKE $${params.length} ESCAPE '|'`);
      }

      if (lastKey !== undefined) {
        params.push(lastKey);
        clauses.push(`"key" > $${params.length}`);
      }

      params.push(CHUNK_SIZE);
      const sql = `SELECT "key", "value", "expires_at" FROM "${this.table}"
        WHERE ${clauses.join(" AND ")}
        ORDER BY "key" ASC
        LIMIT $${params.length}`;

      const result = await this.queryable.query<{ key: string; value: string; expires_at: string | null }>(
        sql,
        params,
      );

      if (result.rows.length === 0) break;

      for (const row of result.rows) {
        yield [
          row.key,
          { value: row.value, expiresAt: row.expires_at === null ? undefined : Number(row.expires_at) },
        ];
        lastKey = row.key;
      }

      if (result.rows.length < CHUNK_SIZE) break;
    }
  }

  async getByPrefix(prefix: string): Promise<KVEntry[]> {
    const result = await this.queryable.query<{ key: string; value: string }>(
      `SELECT "key", "value" FROM "${this.table}"
       WHERE "key" LIKE $1 ESCAPE '|' AND ("expires_at" IS NULL OR "expires_at" > $2)`,
      [`${escapeLike(prefix, "|")}%`, Date.now()],
    );
    return result.rows.map((row) => ({ key: row.key, value: row.value }));
  }

  async deleteByPrefix(prefix: string): Promise<number> {
    const result = await this.queryable.query(`DELETE FROM "${this.table}" WHERE "key" LIKE $1 ESCAPE '|'`, [
      `${escapeLike(prefix, "|")}%`,
    ]);
    return result.rowCount ?? 0;
  }

  async find(where: QueryNode, options: FindOptions = {}, keyPrefix?: string): Promise<KVEntry[]> {
    const compiled = compileWhere(where, this.dialect);
    const params: unknown[] = [...compiled.params];
    const nowIndex = params.push(Date.now());
    const selectPaths = parseSelectPaths(options.select);
    const valueSelect = selectPaths
      ? `${this.dialect.selectValueExpr(selectPaths)} AS "_proj"`
      : `"value"`;

    let sql = `SELECT "key", ${valueSelect} FROM "${this.table}"
       WHERE ("expires_at" IS NULL OR "expires_at" > $${nowIndex}) AND (${compiled.sql})`;
    if (keyPrefix) {
      sql += ` AND "key" LIKE $${params.push(`${escapeLike(keyPrefix, "|")}%`)} ESCAPE '|'`;
    }
    if (options.sort && options.sort.length > 0) {
      sql += ` ORDER BY ${compileOrderBy(options.sort, this.dialect)}`;
    }
    if (options.limit !== undefined) sql += ` LIMIT $${params.push(options.limit)}`;
    if (options.offset !== undefined) sql += ` OFFSET $${params.push(options.offset)}`;

    const result = await this.queryable.query<{ key: string; value?: string; _proj?: unknown }>(sql, params);
    return result.rows.map((row) => ({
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
  ): AsyncGenerator<KVEntry> {
    const compiled = compileWhere(where, this.dialect);
    const baseParams: unknown[] = [...compiled.params];
    const nowIndex = baseParams.push(Date.now());
    const selectPaths = parseSelectPaths(options.select);
    const valueSelect = selectPaths
      ? `${this.dialect.selectValueExpr(selectPaths)} AS "_proj"`
      : `"value"`;
    let baseSql = `SELECT "key", ${valueSelect} FROM "${this.table}"
       WHERE ("expires_at" IS NULL OR "expires_at" > $${nowIndex}) AND (${compiled.sql})`;
    if (keyPrefix) {
      baseSql += ` AND "key" LIKE $${baseParams.push(`${escapeLike(keyPrefix, "|")}%`)} ESCAPE '|'`;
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
        const params = [...baseParams];
        let sql = baseSql;
        if (lastKey !== undefined) {
          sql += ` AND "key" > $${params.push(lastKey)}`;
        }
        sql += ` ORDER BY "key" ASC LIMIT $${params.push(fetchSize)}`;
        if (firstBatch && startOffset > 0) {
          sql += ` OFFSET $${params.push(startOffset)}`;
        }
        firstBatch = false;
        const result = await this.queryable.query<{ key: string; value?: string; _proj?: unknown }>(sql, params);
        if (result.rows.length === 0) break;
        for (const row of result.rows) {
          yield {
            key: row.key,
            value: selectPaths
              ? reconstructProjectedValueJson(row._proj, selectPaths)
              : (row.value as string),
          };
          lastKey = row.key;
          yielded++;
        }
        if (result.rows.length < fetchSize) break;
      }
      return;
    }

    if (options.sort!.length === 1 && startOffset === 0) {
      const spec = options.sort![0]!;
      const target = this.dialect.sortTarget(spec.path, spec.type);
      const sortExpr = target.expr;
      const dirSql = spec.direction === "desc" ? "DESC" : "ASC";
      const baseCursorSql = `SELECT "key", ${valueSelect}, (${sortExpr}) AS "_sort_val" FROM "${this.table}"
       WHERE ("expires_at" IS NULL OR "expires_at" > $${nowIndex}) AND (${compiled.sql})`;
      const withPrefixSql = keyPrefix
        ? `${baseCursorSql} AND "key" LIKE $${baseParams.length} ESCAPE '|'`
        : baseCursorSql;
      let hasCursor = false;
      let lastSortVal: unknown;
      let lastKey: string = "";

      while (yielded < maxTotal) {
        const fetchSize = Math.min(batchSize, maxTotal - yielded);
        const params = [...baseParams];
        let sql = withPrefixSql;
        if (hasCursor) {
          const pred = buildSingleSortKeysetClause({
            dialect: "postgres",
            sortExpr,
            pkExpr: `"key"`,
            direction: spec.direction,
            lastSortVal,
            lastPk: lastKey,
            params,
            wrapSortParam: target.wrapParam,
            formatSortParam: target.formatParam,
          });
          sql += ` AND ${pred}`;
        }
        sql += ` ORDER BY (${sortExpr}) ${dirSql}, "key" ASC LIMIT $${params.push(fetchSize)}`;
        const result = await this.queryable.query<{
          key: string;
          value?: string;
          _proj?: unknown;
          _sort_val?: unknown;
        }>(sql, params);
        if (result.rows.length === 0) break;
        for (const row of result.rows) {
          yield {
            key: row.key,
            value: selectPaths
              ? reconstructProjectedValueJson(row._proj, selectPaths)
              : (row.value as string),
          };
          lastSortVal = row._sort_val;
          lastKey = row.key;
          hasCursor = true;
          yielded++;
        }
        if (result.rows.length < fetchSize) break;
      }
      return;
    }

    const orderBy = compileOrderBy(options.sort!, this.dialect);
    let offset = startOffset;
    while (yielded < maxTotal) {
      const fetchSize = Math.min(batchSize, maxTotal - yielded);
      const params = [...baseParams, fetchSize, offset];
      const sql = `${baseSql} ORDER BY ${orderBy} LIMIT $${baseParams.length + 1} OFFSET $${baseParams.length + 2}`;
      const result = await this.queryable.query<{ key: string; value?: string; _proj?: unknown }>(sql, params);
      if (result.rows.length === 0) break;
      for (const row of result.rows) {
        yield {
          key: row.key,
          value: selectPaths
            ? reconstructProjectedValueJson(row._proj, selectPaths)
            : (row.value as string),
        };
        yielded++;
      }
      if (result.rows.length < fetchSize) break;
      offset += result.rows.length;
    }
  }

  async count(where: QueryNode, keyPrefix?: string): Promise<number> {
    const compiled = compileWhere(where, this.dialect);
    const params: unknown[] = [...compiled.params];
    const nowIndex = params.push(Date.now());

    let sql = `SELECT COUNT(*) AS count FROM "${this.table}"
       WHERE ("expires_at" IS NULL OR "expires_at" > $${nowIndex}) AND (${compiled.sql})`;
    if (keyPrefix) {
      sql += ` AND "key" LIKE $${params.push(`${escapeLike(keyPrefix, "|")}%`)} ESCAPE '|'`;
    }

    const result = await this.queryable.query<{ count: string | number }>(sql, params);
    return Number(result.rows[0]?.count ?? 0);
  }

  async ensureIndex(jsonPath: string): Promise<void> {
    const path = parsePath(jsonPath);
    const safe = jsonPath.replace(/[^A-Za-z0-9]/g, "_");
    const textExpr = this.dialect.scalarAt(path);
    const numericExpr = this.dialect.scalarAt(path, 0);
    const textIdx = safeIndexName(`${this.table}_json_${safe}`);
    const numIdx = safeIndexName(`${this.table}_json_${safe}_num`);
    await this.pool.query(
      `CREATE INDEX IF NOT EXISTS "${textIdx}" ON "${this.table}" ((${textExpr}))`,
    );
    await this.pool.query(
      `CREATE INDEX IF NOT EXISTS "${numIdx}" ON "${this.table}" ((${numericExpr}))`,
    );
  }

  async purgeExpired(): Promise<number> {
    const result = await this.pool.query(
      `DELETE FROM "${this.table}" WHERE "expires_at" IS NOT NULL AND "expires_at" <= $1`,
      [Date.now()],
    );
    let total = result.rowCount ?? 0;

    try {
      const regCheck = await this.pool.query(
        "SELECT to_regclass('kvdb_schema_registry') AS exists",
      );
      if (regCheck.rows[0]?.exists) {
        const regRows = await this.pool.query<{ logical_name: string }>(
          "SELECT logical_name FROM kvdb_schema_registry",
        );
        const now = Date.now();
        for (const r of regRows.rows) {
          if (r.logical_name) {
            const phys = schemaTableName(r.logical_name);
            try {
              const res = await this.pool.query(
                `DELETE FROM "${phys}" WHERE "expires_at" IS NOT NULL AND "expires_at" <= $1`,
                [now],
              );
              total += res.rowCount ?? 0;
            } catch (err) {
              if (!isMissingRelationError(err)) throw err;
            }
          }
        }
      }
    } catch (err) {
      if (!isMissingRelationError(err)) throw err;
    }

    return total;
  }

  async openSchemaTable<Columns extends Record<string, unknown>>(
    name: string,
    schema?: TableSchema<Columns> | MultiKeySchema<Columns>,
  ): Promise<SchemaTableDriver<unknown, Columns> | undefined> {
    const useLock = typeof (this.pool as { connect?: unknown }).connect === "function";
    const client = useLock ? await this.pool.connect() : undefined;
    const exec = client ?? this.pool;
    try {
      if (client) {
        await client.query("BEGIN");
        await client.query("SELECT pg_advisory_xact_lock(hashtext('kvdb_schema:' || $1))", [name]);
      }

      await exec.query(
        "CREATE TABLE IF NOT EXISTS kvdb_schema_registry (logical_name TEXT PRIMARY KEY, schema_json TEXT NOT NULL)",
      );
      const existingResult = await exec.query<{ schema_json: string }>(
        "SELECT schema_json FROM kvdb_schema_registry WHERE logical_name = $1",
        [name],
      );
      const existing = existingResult.rows[0];
      if (existing && schema && !schemasEqual(JSON.parse(existing.schema_json) as TableSchema, schema)) {
        throw new KvdbConfigError(`Schema conflict for table ${name}`);
      }
      const resolved = (schema ?? (existing ? JSON.parse(existing.schema_json) : undefined)) as TableSchema<Columns> | undefined;
      if (!resolved) {
        if (client) await client.query("COMMIT");
        return undefined;
      }
      validateMultiKeySchema(resolved);
      const norm = normalizeTableSchema(resolved);
      const physical = schemaTableName(name);

      if (!existing) {
        const pkSql = `"${norm.primaryKey.name}" ${norm.primaryKey.type === "integer" ? "BIGINT PRIMARY KEY" : "TEXT PRIMARY KEY"}`;
        const definitions = Object.entries(norm.keys)
          .map(([column, definition]) => `"${column}" ${pgType(definition.type)}${definition.nullable === false ? " NOT NULL" : ""}${definition.default !== undefined ? ` DEFAULT ${pgDefault(definition.default)}` : ""}`)
          .join(",\n");
        const tsDefs = norm.timestamps !== false ? ',\n          "created_at" BIGINT NOT NULL,\n          "updated_at" BIGINT NOT NULL' : '';
        await exec.query(`
          CREATE TABLE IF NOT EXISTS "${physical}" (
            ${pkSql},
            ${definitions}${definitions ? "," : ""}
            "value" TEXT NOT NULL,
            "expires_at" BIGINT${tsDefs}
          )
        `);
        const expiresIdx = safeIndexName(`${physical}_expires_at`);
        await exec.query(`CREATE INDEX IF NOT EXISTS "${expiresIdx}" ON "${physical}" ("expires_at")`);
        await exec.query(
          "INSERT INTO kvdb_schema_registry (logical_name, schema_json) VALUES ($1, $2) ON CONFLICT (logical_name) DO NOTHING",
          [name, JSON.stringify(resolved)],
        );
        for (const [column, definition] of Object.entries(norm.keys)) {
          if (definition.index) {
            const idxOpts = typeof definition.index === "object" ? definition.index : {};
            const rawIdxName = idxOpts.name ?? `${physical}_${column}_idx`;
            const idxName = safeIndexName(rawIdxName);
            await exec.query(`CREATE ${idxOpts.unique ? "UNIQUE " : ""}INDEX IF NOT EXISTS "${idxName}" ON "${physical}" ("${column}")`);
          }
        }
        for (const index of norm.indexes) {
          const rawIdxName = index.name ?? `${physical}_${index.keys.join("_")}_idx`;
          const idxName = safeIndexName(rawIdxName);
          await exec.query(
            `CREATE ${index.unique ? "UNIQUE " : ""}INDEX IF NOT EXISTS "${idxName}" ON "${physical}" (${index.keys.map((c) => `"${c}"`).join(", ")})`,
          );
        }
      }
      if (client) {
        await client.query("COMMIT");
      }
      return new PostgresSchemaTable(this.pool, physical, name, resolved, this.txContext);
    } catch (err) {
      if (client) {
        await client.query("ROLLBACK").catch(() => {});
      }
      throw err;
    } finally {
      client?.release();
    }
  }

  raw(): Pool {
    return this.pool;
  }

  async dropSchemaTable(name: string): Promise<void> {
    const physical = schemaTableName(name);
    await this.pool.query(`DROP TABLE IF EXISTS "${physical}" CASCADE`);
    try {
      await this.pool.query("DELETE FROM kvdb_schema_registry WHERE logical_name = $1", [name]);
    } catch {
      // Ignore if registry table does not exist
    }
  }

  async close(): Promise<void> {
    await this.pool.end();
  }
}

