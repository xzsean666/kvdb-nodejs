// Shared helpers for SQLite driver and SQLite cache store (node:sqlite).

import type { DatabaseSync, StatementSync } from "node:sqlite";
import { KvdbConfigError } from "../../core/errors.js";

export const SQLITE_IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/;

let savepointCounter = 0;

/**
 * Execute `action` inside an immediate transaction (outermost) or a savepoint
 * (nested). Ensures savepoints are properly released on both commit and rollback.
 */
export function runSqliteTransaction<T>(
  database: DatabaseSync,
  action: () => T,
  mode: "IMMEDIATE" | "DEFERRED" | "EXCLUSIVE" = "IMMEDIATE",
): T {
  if (database.isTransaction) {
    const sp = `kvdb_sp_${++savepointCounter}`;
    database.exec(`SAVEPOINT ${sp}`);
    try {
      const result = action();
      database.exec(`RELEASE ${sp}`);
      return result;
    } catch (err) {
      try {
        database.exec(`ROLLBACK TO ${sp}`);
        database.exec(`RELEASE ${sp}`);
      } catch {
        // Ignore rollback failure if outer transaction was auto-aborted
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
      // Ignore rollback failure if connection was closed or in invalid state
    }
    throw err;
  }
}

export function closeStatement(stmt: unknown): void {
  try {
    (stmt as { close?: () => void })?.close?.();
  } catch {
    // Ignore close errors
  }
}

export function withSqliteStatement<T>(
  database: DatabaseSync,
  sql: string,
  action: (stmt: StatementSync) => T,
): T {
  const stmt = database.prepare(sql);
  try {
    return action(stmt);
  } finally {
    closeStatement(stmt);
  }
}

export function configureSqliteDatabase(database: DatabaseSync, file: string): void {
  database.exec("PRAGMA case_sensitive_like = ON;");
  database.exec("PRAGMA busy_timeout = 5000;");
  if (file !== ":memory:") {
    database.exec("PRAGMA journal_mode = WAL;");
    database.exec("PRAGMA synchronous = NORMAL;");
    database.exec("PRAGMA mmap_size = 268435456;");
    database.exec("PRAGMA cache_size = -64000;");
  }
  database.exec("PRAGMA temp_store = MEMORY;");
}

export function quoteSqliteIdent(value: string): string {
  if (!SQLITE_IDENTIFIER.test(value)) {
    throw new KvdbConfigError(`Invalid SQL identifier: ${JSON.stringify(value)}`);
  }
  return `"${value}"`;
}

export function getCachedSqliteStatement(
  cache: Map<string, StatementSync>,
  database: DatabaseSync,
  sql: string,
): StatementSync {
  let stmt = cache.get(sql);
  if (stmt) {
    cache.delete(sql);
    cache.set(sql, stmt);
    return stmt;
  }
  if (cache.size >= 128) {
    const oldest = cache.keys().next().value;
    if (oldest !== undefined) {
      closeStatement(cache.get(oldest));
      cache.delete(oldest);
    }
  }
  stmt = database.prepare(sql);
  cache.set(sql, stmt);
  return stmt;
}

export function clearSqliteStatementCache(cache: Map<string, StatementSync>): void {
  for (const stmt of cache.values()) {
    closeStatement(stmt);
  }
  cache.clear();
}

export const SQLITE_BATCH_CHUNK_SIZE = 500;

export function getCachedBatchStatement(
  fullCache: Map<string, StatementSync>,
  variableCache: Map<string, StatementSync>,
  database: DatabaseSync,
  key: string,
  isFullChunk: boolean,
  buildSql: () => string,
  maxVariableEntries = 16,
): StatementSync {
  const target = isFullChunk ? fullCache : variableCache;
  let stmt = target.get(key);
  if (stmt) {
    if (!isFullChunk) {
      target.delete(key);
      target.set(key, stmt);
    }
    return stmt;
  }
  if (!isFullChunk && target.size >= maxVariableEntries) {
    const oldest = target.keys().next().value;
    if (oldest !== undefined) {
      closeStatement(target.get(oldest));
      target.delete(oldest);
    }
  }
  stmt = database.prepare(buildSql());
  target.set(key, stmt);
  return stmt;
}

export function isSqliteMissingTableError(err: unknown): boolean {
  const msg = err instanceof Error ? err.message : String(err);
  return /no such table/i.test(msg);
}
