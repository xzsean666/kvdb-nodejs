// SQLite-backed KVStore for the cache subsystem (docs/SPEC.md §8).
//
// Backs the "sqlite-memory" (file = ":memory:") and "sqlite" (file on disk)
// cache drivers. It is a pure KVStore — no JSON query surface — kept separate
// from the SQLite *driver* (drivers/sqlite) so each file stays small and
// understandable in isolation.
//
// Powered by Node.js built-in `node:sqlite` (DatabaseSync), requiring ZERO
// external native dependencies or C++ compilation.

import { createRequire } from "node:module";
import type { DatabaseSync, StatementSync } from "node:sqlite";

type SqliteModule = { DatabaseSync: typeof DatabaseSync };
let cachedSqliteModule: SqliteModule | undefined;

function loadNodeSqlite(): SqliteModule {
  if (!cachedSqliteModule) {
    const req = createRequire(import.meta.url);
    cachedSqliteModule = req("node:sqlite") as SqliteModule;
  }
  return cachedSqliteModule;
}
import type { KVStore, RawEntry, KVEntry } from "../types.js";
import { expiresAtFromTtl } from "../../core/expiry.js";
import { KvdbConfigError, KvdbConnectionError } from "../../core/errors.js";
import {
  SQLITE_IDENTIFIER,
  closeStatement,
  configureSqliteDatabase,
  runSqliteTransaction,
} from "../../drivers/sqlite/sqlite-utils.js";
import { escapeSqlLike } from "../../drivers/shared/schema-helpers.js";

export interface SqliteStoreOptions {
  /** File path, or ":memory:". Defaults to ":memory:". */
  file?: string;
  /** Physical table name. Defaults to "kvdb_cache". */
  table?: string;
}

export class SqliteCacheStore implements KVStore {
  private static readonly CHUNK_SIZE = 500;
  private static readonly MAX_CACHED_CHUNK_STMTS = 16;

  private readonly database: DatabaseSync;
  private readonly table: string;
  private closed = false;
  private readonly activeIterStatements = new Set<StatementSync>();
  private readonly getManyChunkStmts = new Map<number, StatementSync>();
  private readonly deleteManyChunkStmts = new Map<number, StatementSync>();
  private readonly statements: {
    get: StatementSync;
    upsert: StatementSync;
    delete: StatementSync;
    deleteIfExpired: StatementSync;
    deleteByPrefix: StatementSync;
  };

  constructor(options: SqliteStoreOptions = {}) {
    const table = options.table ?? "kvdb_cache";
    if (!SQLITE_IDENTIFIER.test(table)) {
      throw new KvdbConfigError(`Invalid SQLite cache table name: ${JSON.stringify(table)}`);
    }
    this.table = table;

    const file = options.file ?? ":memory:";
    try {
      const { DatabaseSync: SqliteDatabaseSync } = loadNodeSqlite();
      this.database = new SqliteDatabaseSync(file);
    } catch (cause) {
      throw new KvdbConnectionError(
        'Failed to initialize Node.js built-in "node:sqlite" cache store.',
        { cause },
      );
    }

    try {
      configureSqliteDatabase(this.database, file);
      this.database.exec(`
        CREATE TABLE IF NOT EXISTS "${table}" (
          key        TEXT PRIMARY KEY,
          value      TEXT NOT NULL,
          expires_at INTEGER
        );
        CREATE INDEX IF NOT EXISTS "${table}_expires_at" ON "${table}" (expires_at);
      `);

      this.statements = {
        get: this.database.prepare(`SELECT value, expires_at FROM "${table}" WHERE key = ?`),
        upsert: this.database.prepare(
          `INSERT INTO "${table}" (key, value, expires_at) VALUES (@key, @value, @expiresAt)
           ON CONFLICT(key) DO UPDATE SET value = excluded.value, expires_at = excluded.expires_at`,
        ),
        delete: this.database.prepare(`DELETE FROM "${table}" WHERE key = ?`),
        deleteIfExpired: this.database.prepare(
          `DELETE FROM "${table}" WHERE key = ? AND expires_at IS NOT NULL AND expires_at <= ?`,
        ),
        deleteByPrefix: this.database.prepare(`DELETE FROM "${table}" WHERE key LIKE ? ESCAPE '\\'`),
      };
    } catch (err) {
      try {
        this.database.close();
      } catch {
        // Preserve the original initialization error over secondary close failures.
      }
      throw err;
    }
  }

  private assertOpen(): void {
    if (this.closed) {
      throw new KvdbConnectionError("SqliteCacheStore is closed");
    }
  }

  get(key: string): RawEntry | undefined {
    this.assertOpen();
    const row = this.statements.get.get(key) as
      | { value: string; expires_at: number | null }
      | undefined;
    if (row === undefined) return undefined;
    const now = Date.now();
    if (row.expires_at !== null && row.expires_at <= now) {
      this.statements.deleteIfExpired.run(key, now);
      return undefined;
    }
    return { value: row.value, expiresAt: row.expires_at ?? undefined };
  }

  set(key: string, value: string, ttlMs?: number): void {
    this.assertOpen();
    if (ttlMs !== undefined && (Number.isNaN(ttlMs) || ttlMs <= 0)) {
      this.statements.delete.run(key);
      return;
    }
    this.statements.upsert.run({
      key,
      value,
      expiresAt: expiresAtFromTtl(ttlMs, Date.now()) ?? null,
    });
  }

  delete(key: string): boolean {
    this.assertOpen();
    return Number(this.statements.delete.run(key).changes) > 0;
  }

  has(key: string): boolean {
    return this.get(key) !== undefined;
  }

  clear(): void {
    this.assertOpen();
    this.database.exec(`DELETE FROM "${this.table}"`);
  }

  private getChunkStatement(
    kind: "get" | "delete",
    size: number,
  ): { stmt: StatementSync; transient: boolean } {
    const cache = kind === "get" ? this.getManyChunkStmts : this.deleteManyChunkStmts;
    const existing = cache.get(size);
    if (existing) return { stmt: existing, transient: false };
    const placeholders = new Array<string>(size).fill("?").join(", ");
    const sql =
      kind === "get"
        ? `SELECT key, value, expires_at FROM "${this.table}" WHERE key IN (${placeholders})`
        : `DELETE FROM "${this.table}" WHERE key IN (${placeholders})`;
    const stmt = this.database.prepare(sql);
    if (
      size === SqliteCacheStore.CHUNK_SIZE ||
      cache.size < SqliteCacheStore.MAX_CACHED_CHUNK_STMTS
    ) {
      cache.set(size, stmt);
      return { stmt, transient: false };
    }
    return { stmt, transient: true };
  }

  getMany(keys: string[]): (RawEntry | undefined)[] {
    this.assertOpen();
    if (keys.length === 0) return [];
    const now = Date.now();
    const byKey = new Map<string, RawEntry>();
    const expiredKeys: string[] = [];
    for (let i = 0; i < keys.length; i += SqliteCacheStore.CHUNK_SIZE) {
      const chunk = keys.slice(i, i + SqliteCacheStore.CHUNK_SIZE);
      const { stmt, transient } = this.getChunkStatement("get", chunk.length);
      try {
        const rows = stmt.all(...chunk) as { key: string; value: string; expires_at: number | null }[];
        for (const row of rows) {
          if (row.expires_at !== null && row.expires_at <= now) {
            expiredKeys.push(row.key);
            continue;
          }
          byKey.set(row.key, { value: row.value, expiresAt: row.expires_at ?? undefined });
        }
      } finally {
        if (transient) closeStatement(stmt);
      }
    }
    if (expiredKeys.length > 0) {
      runSqliteTransaction(
        this.database,
        () => {
          for (const expiredKey of expiredKeys) {
            this.statements.deleteIfExpired.run(expiredKey, now);
          }
        },
        "IMMEDIATE",
      );
    }
    return keys.map((k) => byKey.get(k));
  }

  setMany(entries: KVEntry[]): void {
    this.assertOpen();
    if (entries.length === 0) return;
    runSqliteTransaction(this.database, () => {
      for (const entry of entries) this.set(entry.key, entry.value, entry.ttlMs);
    }, "IMMEDIATE");
  }

  deleteMany(keys: string[]): number {
    this.assertOpen();
    if (keys.length === 0) return 0;
    return runSqliteTransaction(this.database, () => {
      let count = 0;
      for (let i = 0; i < keys.length; i += SqliteCacheStore.CHUNK_SIZE) {
        const chunk = keys.slice(i, i + SqliteCacheStore.CHUNK_SIZE);
        const { stmt, transient } = this.getChunkStatement("delete", chunk.length);
        try {
          count += Number(stmt.run(...chunk).changes);
        } finally {
          if (transient) closeStatement(stmt);
        }
      }
      return count;
    }, "IMMEDIATE");
  }

  deleteByPrefix(prefix: string): number {
    this.assertOpen();
    const escaped = `${escapeSqlLike(prefix)}%`;
    return Number(this.statements.deleteByPrefix.run(escaped).changes);
  }

  /** Remove all expired cache entries from disk/memory and return the removed count. */
  purgeExpired(): number {
    this.assertOpen();
    const stmt = this.database.prepare(
      `DELETE FROM "${this.table}" WHERE expires_at IS NOT NULL AND expires_at <= ?`,
    );
    try {
      return Number(stmt.run(Date.now()).changes);
    } finally {
      closeStatement(stmt);
    }
  }

  async *iterator(prefix?: string): AsyncGenerator<[string, RawEntry]> {
    this.assertOpen();
    const now = Date.now();
    const where =
      prefix === undefined
        ? "expires_at IS NULL OR expires_at > ?"
        : `key LIKE ? ESCAPE '\\' AND (expires_at IS NULL OR expires_at > ?)`;
    const params = prefix === undefined ? [now] : [`${escapeSqlLike(prefix)}%`, now];
    const statement = this.database.prepare(
      `SELECT key, value, expires_at FROM "${this.table}" WHERE ${where}`,
    );
    this.activeIterStatements.add(statement);
    try {
      for (const row of statement.iterate(...params) as Iterable<{
        key: string;
        value: string;
        expires_at: number | null;
      }>) {
        if (this.closed) return;
        yield [row.key, { value: row.value, expiresAt: row.expires_at ?? undefined }];
        if (this.closed) return;
      }
    } finally {
      this.activeIterStatements.delete(statement);
      closeStatement(statement);
    }
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const stmt of this.activeIterStatements) closeStatement(stmt);
    this.activeIterStatements.clear();
    for (const stmt of this.getManyChunkStmts.values()) closeStatement(stmt);
    this.getManyChunkStmts.clear();
    for (const stmt of this.deleteManyChunkStmts.values()) closeStatement(stmt);
    this.deleteManyChunkStmts.clear();
    closeStatement(this.statements?.get);
    closeStatement(this.statements?.upsert);
    closeStatement(this.statements?.delete);
    closeStatement(this.statements?.deleteIfExpired);
    closeStatement(this.statements?.deleteByPrefix);
    this.database.close();
  }
}
