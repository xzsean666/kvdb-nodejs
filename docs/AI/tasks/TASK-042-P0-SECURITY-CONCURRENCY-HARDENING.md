# TASK-042: 安全漏洞与高并发原子性 P0 加固

## Objective
修复全局审计发现的全部 P0 安全漏洞（SQL 注入、Redis Glob 注入、Mongo 操作符注入、原型污染绕过、查询/序列化 DoS）及高并发原子性竞态（MongoDB CAS、分布式锁、幂等守护、限流器、任务队列、装饰器缓存键与严格未使用变量）。

## Scope
- `src/drivers/mysql/mysql-driver.ts`: 修复 `getRecordByKey` 未校验列名导致的 SQL 注入、`find`/`count` 缺少 `validateQueryColumns`、公开构造函数校验表名、`addKey`/`addIndex` 索引名校验与安全截断、`mysqlDefault` 反斜杠转义。
- `src/drivers/postgres/postgres-driver.ts`: 公开构造函数校验表名、`ensureIndex`/`addKey`/`addIndex` 索引名安全截断、修复 `getRecordByKey` 原型链查找。
- `src/drivers/sqlite/sqlite-driver.ts`: 修复 `getRecordByKey` 使用 `Object.hasOwn`。
- `src/core/table-schema.ts`: 修复 `evolveSchemaAddKey` 未校验 `definition.index.name`、忽略 `norm.timestamps` 及 `matchesType` 边界。
- `src/drivers/mongodb/mongodb-driver.ts` & `compiler.ts`: 修复 `compileCompare` `$eq` 操作符注入、`MongoDriver.get/delete/...` 用 `{ $eq: key }`、`MongoDriver.update` 与 `MongoSchemaTable.updateRecord` 并发新建/过期原子抢占与全字段 CAS、`getRecordByKey` `Object.hasOwn`、`ensureIndex` `parsePath` 校验。
- `src/drivers/redis/redis-driver.ts`: 增加 Redis `SCAN MATCH` Glob 字符转义、`get()` 原子 Lua 读取。
- `src/query/parser.ts` & `compiler.ts` & `evaluator.ts` & `src/core/serializer.ts`: 补齐 `parseColumnField` / `parseSort` 原型污染检查、AST 递归深度上限（64）、`toJSON()` 递归深度计入、`parseSort` direction 校验、`$in`/`$nin` 上限与数组校验、`serialize(undefined)` 显式报错。
- `src/lock/lock.ts`、`src/idempotency/idempotent.ts`、`src/limiter/rate-limiter.ts`、`src/queue/queue.ts`、`src/queue/worker.ts`、`src/decorators/cache-key.ts`、`src/decorators/cacheable.ts`: 修复锁释放误改他人 TTL 与吞错、幂等 `isClaimer` 重试污染/共享缓存穿透/token 守卫、限流负数绕过与先检后扣、队列 `ack/nack/heartbeat` 原子化/毒丸上限/`schedule` 冒号解析/`Worker.close` 竞态、装饰器静默碰撞。
- `src/core/table.ts`、`test/unit/streaming-and-perf.test.ts`、`src/core/kvdb.ts`: 修复 `tsc --noUnusedLocals --noUnusedParameters` 2 处报错及 `healthCheck` 错误脱敏。

## Dependencies
TASK-041

## Acceptance Criteria
1. `pnpm exec tsc --noEmit --noUnusedLocals --noUnusedParameters` 0 错误通过。
2. 所有安全与并发 P0 场景均有新增单元测试覆盖且 `pnpm test` 100% 通过。
3. 公共 API 保持完全向后兼容。

## Status
TODO
