# TASK-047: P0 安全漏洞、内部表隔离与并发原子性加固

## Objective
修复全仓审计发现的 P0 安全漏洞、MySQL 大小写碰撞、Redis 双重前缀、分布式锁/幂等状态机/限流器并发竞态及内部协调表缓存污染问题。

## Scope
- `src/drivers/mongodb/mongodb-driver.ts` & `src/core/table.ts`: `MongoSchemaTable.delete`/`deleteRecords`、`MongoDriver.getMany`/`deleteMany` 与 `Table` 入口补齐 `assertPrimitiveKey` 主键校验，阻断 NoSQL 操作符注入。
- `src/drivers/mysql/mysql-driver.ts` & `src/drivers/postgres/postgres-driver.ts`: MySQL 建表使用 `COLLATE utf8mb4_bin` 防止大小写键碰撞；MySQL/PG `LIKE` 补齐显式 `ESCAPE`；SQL 驱动 `json` 二级列统一改用 `serialize` / `deserialize`。
- `src/core/kvdb.ts`: 修复 `RedisDriverFactory` 与 `Table.scope` 的 `tablePrefix` 双重拼接；隔离内部协调表缓存防止外部先开表污染 `autoBatch`/`cache` 配置；增强 `healthCheck()` 与 `getDriver()` 连接串凭据脱敏。
- `src/query/parser.ts`、`src/query/compiler.ts`、`src/drivers/*/dialect.ts`、`src/core/table-schema.ts`: 校验 `CompareOp` 合法性、SQL 方言 JSON 路径单引号转义、`Number.isSafeInteger` 校验索引段、`parseSort` 数组校验及 `Object.hasOwn`。
- `src/lock/lock.ts`、`src/idempotency/idempotent.ts`、`src/limiter/rate-limiter.ts`: 修复 `LockManager.extend()` 校验 `curr.expiresAt > Date.now()` 及参数边界；修复 `IdempotencyManager` 超时慢请求覆盖已成功结果；修复 `RateLimiter` 超限请求污染计数。

## Allowed Files
`src/drivers/mongodb/mongodb-driver.ts`, `src/drivers/mysql/mysql-driver.ts`, `src/drivers/postgres/postgres-driver.ts`, `src/drivers/sqlite/sqlite-driver.ts`, `src/drivers/*/dialect.ts`, `src/core/kvdb.ts`, `src/core/table.ts`, `src/core/table-schema.ts`, `src/query/parser.ts`, `src/query/compiler.ts`, `src/lock/lock.ts`, `src/idempotency/idempotent.ts`, `src/limiter/rate-limiter.ts`, `test/unit/task047-security-concurrency.test.ts`

## Dependencies
TASK-046

## Acceptance Criteria
1. MongoDB `SchemaTable.delete({ $ne: null })` 等非原始主键直接抛出明确错误。
2. MySQL 建表 DDL 包含 `COLLATE utf8mb4_bin`；Redis `KVDB({ driver: "redis", tablePrefix: "app:" })` 不再重复拼接前缀。
3. 分布式锁 `release()` 后并发在途 `extend()` 无法复活锁；幂等超时慢执行器无法覆盖新结果；限流拒绝对计数不产生污染。
4. 内部表 `_kvdb_*` 先被外部 `db.table()` 访问时不破坏后续 `db.lock()` / `db.rateLimiter()` / `db.idempotent` 的 `autoBatch: false` 与 `cache: false`。
5. 严格 `tsc --noEmit --noUnusedLocals --noUnusedParameters` 0 错误，单测 100% 通过。

## Verification Commands
- `pnpm exec tsc --noEmit --noUnusedLocals --noUnusedParameters`
- `pnpm test`

## Status
DONE
