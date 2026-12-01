# TASK-044: 核心语义一致性与可靠性修复

## Objective
修复 `softDelete` 语义绕过、TTL 边界一致性、`WriteBatcher` 合并漏洞、`Cache` 失效竞争、`KVDB` 生命周期锁、Query AST 方言一致性与 Cron 边界问题。

## Scope
- `src/core/soft-delete.ts` & `src/core/table.ts`: 修复 `deleteMany`、`deleteByPrefix`、`getBy`、`getByPrefix`、`update`、`increment`/`decrement` 的软删除语义；修复 `delete`/`restore` 丢失 TTL、Schema 必填列报错、数组与 `{ _value }` 损坏；修复 `limit`/`offset` 分页与 `count()` 性能。
- `src/core/expiry.ts`、`src/cache/stores/memory-store.ts`、`src/cache/stores/sqlite-store.ts`、`src/drivers/*`: 统一 `ttlMs <= 0`、`NaN`、`< 1ms` 及 `ttlFromExpiry` 边界语义。
- `src/core/batcher.ts` & `src/core/table.ts`: 修复 `delete -> set` 返回值、`ttlMs - elapsed <= 0` 行为、跨批次 `flush()` 错误隔离、`timer.unref?.()`、批量 `deleteMany`、`clear()`/`deleteByPrefix()`/`dropTable()` 清理点查缓存、`updateRecord` 保留缓存 TTL。
- `src/core/kvdb.ts`: 修复 `close()` 幂等并发锁与关闭后拒绝操作、`table()` 重复打开配置冲突校验、`ttlCleanupIntervalMs` 校验。
- `src/cache/cache.ts`、`src/plugins/runtime.ts`、`src/adapters/keyv.ts`、`src/schedule/cron-parser.ts`: 修复 `Cache.wrap` 版本栅栏、`HookRuntime` undefined 防护与拷贝遍历、`Keyv.iterator` 流式与 namespace 处理、`Cron` 严格解析/OR 语义/不可达日期防死循环。
- `src/query/compiler.ts` & `src/query/evaluator.ts`: 修复 `$ne: null`、`$in`/`$nin` 空/null 与混合类型、字符串范围比较与确定性排序。

## Dependencies
TASK-043

## Acceptance Criteria
1. 所有边缘用例（softDelete、TTL<=0/NaN、WriteBatcher 合并、Cron 极值、Query `$ne: null`）均通过专项单测。
2. `pnpm exec tsc --noEmit --noUnusedLocals --noUnusedParameters`、`pnpm test`、`pnpm build` 100% 通过。

## Status
TODO
