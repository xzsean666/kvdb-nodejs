# TASK-048: 序列化、缓存与微批写热路径性能优化

## Objective
消除写入路径多余的规范化排序与双重序列化开销，升级 Query Cache 为 O(1) 版本号失效，修复缓存读取与 WriteBatcher 并发一致性并提升指标精度。

## Scope
- `src/core/table.ts` & `src/cache/cache.ts`: 持久化与缓存写入切至 `serializeFast()`，仅 Query Cache Key 使用 `stableStringify`；Query Cache 改用表级版本号前缀实现 O(1) 逻辑失效。
- `src/cache/cache.ts` & `src/core/table.ts`: `Cache.readRaw()` 回填 L1 前校验 `currentVersion(key)`；`Table.getMany()` 接入缓存读通与回填；修复 `Table.update()` 与 `WriteBatcher` 并发写入竞争。
- `src/core/batcher.ts` & `src/core/table.ts`: `WriteBatcher` 背压改 `while` 循环、Schema 删除批处理复用 `deleteRecords`、定时器 `.unref()` 对齐实现与注释。
- `src/core/table.ts` & `bench/bench-core.ts`: 改用 `performance.now()` 采集亚毫秒延迟指标并补全批量/查询指标埋点；修复 `bench/bench-core.ts` 配置字段笔误。

## Allowed Files
`src/core/table.ts`, `src/core/batcher.ts`, `src/cache/cache.ts`, `src/cache/stores/memory-store.ts`, `src/metrics/metrics.ts`, `bench/bench-core.ts`, `test/unit/task048-perf-cache-batch.test.ts`

## Dependencies
TASK-047

## Acceptance Criteria
1. `Table` 与 `Cache` 写入路径使用 `serializeFast()`，基准测试吞吐提升且确定性 Query Cache Key 保持不变。
2. Query Cache 写入失效不再全量遍历 `MemoryStore` 或触发 Redis `SCAN`，通过表级 epoch 版本递增实现 O(1) 失效。
3. `Table.getMany()` 命中并回填缓存；`Cache.readRaw()` 并发写删除时不回填脏数据。
4. `MetricsCollector` 能准确记录亚毫秒延迟（不再全部归零）。

## Verification Commands
- `pnpm exec tsc --noEmit --noUnusedLocals --noUnusedParameters`
- `pnpm test`
- `pnpm bench`

## Status
DONE
