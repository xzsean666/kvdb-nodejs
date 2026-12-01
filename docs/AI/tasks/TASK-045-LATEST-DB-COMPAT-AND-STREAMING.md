# TASK-045: 最新数据库版本适配与全驱动真流式性能升级

## Objective
升级适配最新稳定版数据库（MySQL 8.4/9.x、PostgreSQL 18/19、MongoDB 8/9、Redis 8.x、Node 24/26 `node:sqlite`），并补齐全驱动真流式 `findCursor` 与底层性能瓶颈优化。

## Scope
- `src/drivers/mysql/`: 探测 MySQL vs MariaDB 版本，对 MySQL 8.0.20+/8.4/9.x 采用 `AS new_row ON DUPLICATE KEY UPDATE col = new_row.col` 消除 Warning 1287；`MysqlDialect` 升级 `JSON_VALUE(... RETURNING DOUBLE NULL ON EMPTY NULL ON ERROR)`；修复 `setMany` 主键排序与多行合并、`iterator()` 分页流式、`findCursor()` 实现、`ESCAPE '\\'` 显式声明、Schema 表过期清理。
- `src/drivers/postgres/`: `openSchemaTable` 事务咨询锁防并发建表冲突；`PostgresDialect` 支持数值 `ORDER BY` 与安全路径；实现 Keyset/游标真流式 `findCursor()`；修复 `parseColumns` JSONB 双重解析与 `null` 存储。
- `src/drivers/mongodb/`: 主集合 `kvdb_kv` 建立 `{ expiresAt: 1 }` 索引；实现原生 `FindCursor` 流式 `findCursor()`。
- `src/drivers/redis/`: 解除 `scanKeys` 10,000 硬上限（流式 `SCAN` 边扫边删）；实现 `findCursor()`；优化 `get()` 原子 Lua、`deleteByPrefix()` 批删与 `ioredis` `keyPrefix` 兼容。
- `src/drivers/sqlite/`: 修复 `iterator()` 未关闭句柄、`addKey` 未关闭旧句柄、`findCursor` 独立 `StatementSync` 防并发冲突、`SqliteDialect` 连字符路径加引号。
- `src/metrics/metrics.ts` & `src/cache/stores/sqlite-store.ts`: `MetricsCollector` 改用 O(1) 环形缓冲区、`NaN` 防护与最近秩分位数、`LockManager` 接入锁指标；`SqliteCacheStore` 补齐 `purgeExpired()` 与幂等 `close()`。

## Dependencies
TASK-044

## Acceptance Criteria
1. 5 大驱动全部实现真流式 `findCursor` 与最新数据库语法/协议适配。
2. `pnpm exec tsc --noEmit --noUnusedLocals --noUnusedParameters`、`pnpm test`、`pnpm bench`、`pnpm build` 100% 通过。

## Status
TODO
