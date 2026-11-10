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

const IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/;

function closeStatement(stmt: unknown): void {
  try {
    (stmt as { close?: () => void })?.close?.();
  } catch {
    // Ignore close errors
  }
}

let savepointId = 0;

function runTransaction<T>(
  database: DatabaseSync,
  action: () => T,
  mode: "IMMEDIATE" | "DEFERRED" | "EXCLUSIVE" = "IMMEDIATE",
): T {
  if (database.isTransaction) {
    const sp = `cache_sp_${++savepointId}`;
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
      // Ignore rollback failure if connection was closed
    }
    throw err;
  }
}

export interface SqliteStoreOptions {
  /** File path, or ":memory:". Defaults to ":memory:". */
  file?: string;
  /** Physical table name. Defaults to "kvdb_cache". */
  table?: string;
}

export class SqliteCacheStore implements KVStore {
  private readonly database: DatabaseSync;
  private readonly table: string;
  private readonly statements: {
    get: StatementSync;
    upsert: StatementSync;
    delete: StatementSync;
    deleteByPrefix: StatementSync;
  };

  constructor(options: SqliteStoreOptions = {}) {
    const table = options.table ?? "kvdb_cache";
    if (!IDENTIFIER.test(table)) {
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
    this.statements.upsert.run({
      key,
      value,
      expiresAt: expiresAtFromTtl(ttlMs, Date.now()) ?? null,
    });
  }

  delete(key: string): boolean {
    return Number(this.statements.delete.run(key).changes) > 0;
  }

  has(key: string): boolean {
    return this.get(key) !== undefined;
  }

  clear(): void {
    this.database.exec(`DELETE FROM "${this.table}"`);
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

  deleteByPrefix(prefix: string): number {
    const escaped = `${escapeLike(prefix)}%`;
    return Number(this.statements.deleteByPrefix.run(escaped).changes);
  }

  async *iterator(prefix?: string): AsyncGenerator<[string, RawEntry]> {
    const now = Date.now();
    const where =
      prefix === undefined
        ? "expires_at IS NULL OR expires_at > ?"
        : `key LIKE ? ESCAPE '\\' AND (expires_at IS NULL OR expires_at > ?)`;
    const params = prefix === undefined ? [now] : [`${escapeLike(prefix)}%`, now];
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
    closeStatement(this.statements?.get);
    closeStatement(this.statements?.upsert);
    closeStatement(this.statements?.delete);
    closeStatement(this.statements?.deleteByPrefix);
    this.database.close();
  }
}

function escapeLike(prefix: string): string {
  return prefix.replace(/[\\%_]/g, (char) => `\\${char}`);
}
