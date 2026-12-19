// Driver factory resolution, URL scheme detection, and cross-driver pool config mapping.
// Extracted from `src/core/kvdb.ts` to keep the KVDB facade concise and AI-readable.

import type { DriverFactory } from "../drivers/types.js";
import { SqliteDriverFactory } from "../drivers/sqlite/sqlite-driver.js";
import { PostgresDriverFactory } from "../drivers/postgres/postgres-driver.js";
import { MongoDriverFactory } from "../drivers/mongodb/mongodb-driver.js";
import { RedisDriverFactory } from "../drivers/redis/redis-driver.js";
import { MysqlDriverFactory } from "../drivers/mysql/mysql-driver.js";
import { KvdbConfigError } from "./errors.js";
import type { KVDBDriverName, KVDBOptions, KVDBPoolConfig } from "./kvdb.js";

export function detectDriverFromUrl(url: string): KVDBDriverName {
  const trimmed = url.trim().toLowerCase();
  if (trimmed.startsWith("postgres://") || trimmed.startsWith("postgresql://")) {
    return "postgresql";
  }
  if (trimmed.startsWith("mysql://") || trimmed.startsWith("mysql2://") || trimmed.startsWith("mariadb://")) {
    return "mysql";
  }
  if (trimmed.startsWith("mongodb://") || trimmed.startsWith("mongodb+srv://")) {
    return "mongodb";
  }
  if (trimmed.startsWith("redis://") || trimmed.startsWith("rediss://")) {
    return "redis";
  }
  if (trimmed.startsWith("sqlite://") || trimmed.startsWith("sqlite:")) {
    return "sqlite";
  }
  const schemeMatch = /^([a-z][a-z0-9+.-]*):\/\//i.exec(trimmed);
  if (schemeMatch) {
    throw new KvdbConfigError(
      `Unsupported database URL scheme "${schemeMatch[1]}://". Supported schemes: sqlite://, postgres://, postgresql://, mysql://, mysql2://, mariadb://, mongodb://, mongodb+srv://, redis://, rediss:// (or pass a local SQLite file path / ":memory:").`,
    );
  }
  return "sqlite";
}

export function normalizeSqliteUrl(url: string): string {
  const trimmed = url.trim();
  if (trimmed === "sqlite::memory:" || trimmed === "sqlite://:memory:") {
    return ":memory:";
  }
  if (trimmed.startsWith("sqlite://")) {
    return trimmed.slice("sqlite://".length);
  }
  if (trimmed.startsWith("sqlite:")) {
    return trimmed.slice("sqlite:".length);
  }
  return url;
}

export function mergePoolConfig(
  driver: KVDBDriverName,
  shortcut?: KVDBPoolConfig,
  rawPool?: Record<string, unknown>,
): Record<string, unknown> | undefined {
  if (!shortcut && !rawPool) return undefined;
  const mapped: Record<string, unknown> = {};
  if (shortcut) {
    if (driver === "postgresql") {
      if (shortcut.maxConnections !== undefined) mapped.max = shortcut.maxConnections;
      if (shortcut.connectTimeoutMs !== undefined) mapped.connectionTimeoutMillis = shortcut.connectTimeoutMs;
      if (shortcut.idleTimeoutMs !== undefined) mapped.idleTimeoutMillis = shortcut.idleTimeoutMs;
    } else if (driver === "mysql") {
      if (shortcut.maxConnections !== undefined) mapped.connectionLimit = shortcut.maxConnections;
      if (shortcut.connectTimeoutMs !== undefined) mapped.connectTimeout = shortcut.connectTimeoutMs;
      if (shortcut.idleTimeoutMs !== undefined) mapped.idleTimeout = shortcut.idleTimeoutMs;
    } else if (driver === "mongodb") {
      if (shortcut.maxConnections !== undefined) mapped.maxPoolSize = shortcut.maxConnections;
      if (shortcut.connectTimeoutMs !== undefined) mapped.connectTimeoutMS = shortcut.connectTimeoutMs;
      if (shortcut.idleTimeoutMs !== undefined) mapped.maxIdleTimeMS = shortcut.idleTimeoutMs;
    } else if (driver === "redis") {
      if (shortcut.connectTimeoutMs !== undefined) mapped.connectTimeout = shortcut.connectTimeoutMs;
    }
  }
  return { ...mapped, ...rawPool };
}

export function createDriverFactory(options: KVDBOptions & { driver: KVDBDriverName }): DriverFactory {
  const mergedPool = mergePoolConfig(options.driver, options.poolConfig, options.pool);
  switch (options.driver) {
    case "sqlite":
      return new SqliteDriverFactory({
        url: options.url ? normalizeSqliteUrl(options.url) : undefined,
        table: options.table,
        indexes: options.indexes,
      });
    case "postgresql":
      if (options.url === undefined) {
        throw new KvdbConfigError("The PostgreSQL driver requires a connection `url`.");
      }
      return new PostgresDriverFactory({
        url: options.url,
        table: options.table,
        indexes: options.indexes,
        poolOptions: mergedPool,
      });
    case "mongodb":
      if (options.url === undefined) {
        throw new KvdbConfigError("The MongoDB driver requires a connection `url`.");
      }
      return new MongoDriverFactory({
        url: options.url,
        collection: options.table,
        indexes: options.indexes,
        clientOptions: mergedPool,
      });
    case "redis":
      return new RedisDriverFactory({
        url: options.url,
        redisOptions: mergedPool,
      });
    case "mysql":
      if (options.url === undefined) {
        throw new KvdbConfigError("The MySQL driver requires a connection `url`.");
      }
      return new MysqlDriverFactory({
        url: options.url,
        table: options.table,
        indexes: options.indexes,
        poolOptions: mergedPool,
      });
    default: {
      const unknown: never = options.driver;
      throw new KvdbConfigError(`Unknown driver: ${JSON.stringify(unknown)}`);
    }
  }
}
