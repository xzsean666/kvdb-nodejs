# TASK-052: 排序复合 Keyset 游标、自适应 WriteBatcher 与 Blob 流式管道

## Objective
消除 PG/MySQL 带自定义 `sort` 字段的 `findCursor` 深分页 `OFFSET` 退化；为 `WriteBatcher` 新增低尾延迟自适应模式；升级 `BlobStorage.putBlobStream` / `getBlobStream` 为并发管道流。

## Scope
- `src/drivers/postgres/postgres-driver.ts`, `src/drivers/mysql/mysql-driver.ts`: 在 `findCursor`（KV 与 SchemaTable，单列 `sort` 且 `offset === 0` 时）基于 NULL-safe 分支谓词与主键 `"key" ASC` 唯一 tiebreaker 实现复合 Keyset 键集分页；多列复合排序保留安全 `OFFSET` 回退。
- `src/core/batcher.ts`: 新增可选 `adaptive?: boolean`（默认 `false` 保持兼容性）；开启后队列空闲突发首写通过 `queueMicrotask` 0ms 刷盘且保持同 tick 合并，高并发在途期间自动转回窗口聚合。
- `src/blob/blob.ts`: `putBlobStream` 使用有界并发 upload pool（默认 4）并行落库分片；`getBlobStream` 使用双缓冲滑窗预取（Lookahead）边消费边加载下一批分片。

## Allowed Files
`src/drivers/postgres/postgres-driver.ts`, `src/drivers/mysql/mysql-driver.ts`, `src/core/batcher.ts`, `src/blob/blob.ts`, `test/unit/task052-cursor-adaptive-blob.test.ts`

## Dependencies
TASK-051

## Acceptance Criteria
1. PG/MySQL 单字段 `sort` 的 `findCursor` 生成带 tiebreaker 的键集推进游标，不再依赖递增 `OFFSET`（含 `NULL` 值语义对齐）。
2. `WriteBatcher({ adaptive: true })` 首写无需等待 20ms 定时器，同步突发写入仍合并为单次物理批次。
3. `putBlobStream` / `getBlobStream` 并发流式分片读写正确无序错或内存暴涨。

## Verification Commands
- `pnpm exec tsc --noEmit --noUnusedLocals --noUnusedParameters`
- `pnpm test`

## Status
DONE
