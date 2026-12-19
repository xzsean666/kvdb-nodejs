# TASK-053: 数组操作符 (`$all` / `$size`) 与 Redis 原生原子 Lua 快路径

## Objective
扩展查询引擎支持数组 `$all` / `$size` 操作符；在保持五驱动统一 API 不变的前提下，为 Redis 驱动增加分布式锁与限流器的单 RTT 原生原子快路径。

## Scope
- `src/query/ast.ts`, `src/query/parser.ts`, `src/query/evaluator.ts`, `src/query/compiler.ts`: 新增 `$all` 与 `$size` 解析、校验、内存求值及 SQL 编译。
- `src/drivers/sqlite/dialect.ts`, `src/drivers/postgres/dialect.ts`, `src/drivers/mysql/dialect.ts`, `src/drivers/mongodb/compiler.ts`: 实现 `$all` / `$size` 的跨引擎精确翻译。
- `src/drivers/types.ts`, `src/drivers/redis/redis-driver.ts`, `src/lock/lock.ts`, `src/limiter/rate-limiter.ts`: 在 `Driver` 定义可选原生原语 (`nativeAcquireLock` / `nativeExtendLock` / `nativeReleaseLock` / `nativeRateLimitConsume`)，Redis 驱动用单次 `SET NX PX` / Lua 脚本实现 1-RTT 原子锁与滑动窗口限流。

## Allowed Files
`src/query/*`, `src/drivers/*`, `src/lock/*`, `src/limiter/*`, `test/unit/task053-array-ops-redis-fastpath.test.ts`

## Dependencies
TASK-052

## Acceptance Criteria
1. `$all` 与 `$size` 在 SQLite、Postgres、MySQL、MongoDB 与 Redis 内存求值器上语义一致且对非法操作数严格报错。
2. Redis 驱动下 `LockManager` 与 `RateLimiter` 自动路由至单 RTT 原生快路径，锁释放/过期/重入及限流超限行为与通用实现完全等价。

## Verification Commands
- `pnpm exec tsc --noEmit --noUnusedLocals --noUnusedParameters`
- `pnpm test`

## Status
DONE
