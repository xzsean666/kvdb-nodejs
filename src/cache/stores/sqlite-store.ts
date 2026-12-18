// SQLite-backed KVStore for the cache subsystem (docs/SPEC.md §8).
//
// Backs the "sqlite-memory" (file = ":memory:") and "sqlite" (file on disk)
// cache drivers. It is a pure KVStore — no JSON query surface — kept separate
// from the SQLite *driver* (drivers/sqlite) so each file stays small and
// understandable in isolation.
//
// Powered by Node.js built-in `node:sqlite` (DatabaseSync), requiring ZERO
// external native dependencies or C++ compilation.

import { DatabaseSync, type StatementSync } from "node:sqlite";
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
  private readonly database: DatabaseSync;
  private readonly table: string;
  private closed = false;
  private readonly statements: {
    get: StatementSync;
    upsert: StatementSync;
    delete: StatementSync;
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
      this.database = new DatabaseSync(file);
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
        deleteByPrefix: this.database.prepare(`DELETE FROM "${table}" WHERE key LIKE ? ESCAPE '\\'`),
      };
    } catch (err) {
      try {
        this.database.close();
      } catch {}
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
    if (row.expires_at !== null && row.expires_at <= Date.now()) {
      this.statements.delete.run(key);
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

  getMany(keys: string[]): (RawEntry | undefined)[] {
    this.assertOpen();
    if (keys.length === 0) return [];
    const now = Date.now();
    const byKey = new Map<string, RawEntry>();
    const expiredKeys: string[] = [];
    const CHUNK_SIZE = 500;
    for (let i = 0; i < keys.length; i += CHUNK_SIZE) {
      const chunk = keys.slice(i, i + CHUNK_SIZE);
      const placeholders = chunk.map(() => "?").join(", ");
      const stmt = this.database.prepare(
        `SELECT key, value, expires_at FROM "${this.table}" WHERE key IN (${placeholders})`,
      );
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
        closeStatement(stmt);
      }
    }
    if (expiredKeys.length > 0) {
      this.deleteMany(expiredKeys);
    }
    return keys.map((k) => byKey.get(k));
  }

  setMany(entries: KVEntry[]): void {
    this.assertOpen();
    runSqliteTransaction(this.database, () => {
      for (const entry of entries) this.set(entry.key, entry.value, entry.ttlMs);
    }, "IMMEDIATE");
  }

  deleteMany(keys: string[]): number {
    this.assertOpen();
    if (keys.length === 0) return 0;
    return runSqliteTransaction(this.database, () => {
      let count = 0;
      const CHUNK_SIZE = 500;
      for (let i = 0; i < keys.length; i += CHUNK_SIZE) {
        const chunk = keys.slice(i, i + CHUNK_SIZE);
        const placeholders = chunk.map(() => "?").join(", ");
        const stmt = this.database.prepare(
          `DELETE FROM "${this.table}" WHERE key IN (${placeholders})`,
        );
        try {
          count += Number(stmt.run(...chunk).changes);
        } finally {
          closeStatement(stmt);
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

  close(): void {
    if (this.closed) return;
    this.closed = true;
    closeStatement(this.statements?.get);
    closeStatement(this.statements?.upsert);
    closeStatement(this.statements?.delete);
    closeStatement(this.statements?.deleteByPrefix);
    this.database.close();
  }
}
