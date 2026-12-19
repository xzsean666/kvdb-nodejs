# TASK-049: 全驱动真流式游标、MySQL/PG 性能对齐与 PubSub/Blob 升级

## Objective
改进 Postgres 与 MySQL `findCursor` 避免 OFFSET O(N^2) 扫描，优化 SQLite LRU 语句缓存与 MySQL 过期清理/建表锁，升级 PubSub 游标与 Blob 流式隔离。

## Scope
- `src/drivers/postgres/postgres-driver.ts` & `src/drivers/mysql/mysql-driver.ts`: `findCursor` 支持基于主键 Keyset 分页（无自定义 sort 时）及事务游标优化，消除大表 `OFFSET` $O(N^2)$ 退化；MySQL 补齐惰性 TTL 清理与 `GET_LOCK` 并发建表保护。
- `src/drivers/sqlite/sqlite-driver.ts`: `getCachedStatement` 升级为真 LRU 淘汰。
- `src/pubsub/pubsub.ts`: 采用 `(timestamp, id)` 复合推进游标解决同毫秒 >100 条丢消息与跨实例时钟偏差，增加闲时退避/可配轮询策略。
- `src/blob/blob.ts`: 分块读写绕过点查缓存避免缓存污染，统一绝对过期时间与并发版本清理，新增 `putBlobStream` / `getBlobStream` 流式接口。

## Allowed Files
`src/drivers/postgres/postgres-driver.ts`, `src/drivers/mysql/mysql-driver.ts`, `src/drivers/sqlite/sqlite-driver.ts`, `src/pubsub/pubsub.ts`, `src/pubsub/types.ts`, `src/blob/blob.ts`, `src/blob/types.ts`, `src/core/table.ts`, `src/index.ts`, `test/unit/task049-streaming-pubsub-blob.test.ts`

## Dependencies
TASK-048

## Acceptance Criteria
1. SQLite `getCachedStatement` 在命中时刷新 LRU 顺序，高频查询语句不被误淘汰。
2. PG/MySQL `findCursor` 在默认顺序遍历下使用键集游标分页，无 `OFFSET` 性能退化。
3. PubSub 在同毫秒发送 >100 条事件时 100% 全部投递无遗漏；Blob 分块不污染表缓存并支持 Stream 读写。

## Verification Commands
- `pnpm exec tsc --noEmit --noUnusedLocals --noUnusedParameters`
- `pnpm test`

## Status
DONE
