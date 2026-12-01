# TASK-043: 代码冗余消除与核心模块重构

## Objective
消除跨驱动与核心模块中的重复代码，拆瘦超大 `src/core/table.ts`（1806 行），提升模块化与可维护性。

## Scope
- `src/drivers/sqlite/sqlite-utils.ts` (新建): 统一 `SqliteDriver` 与 `SqliteCacheStore` 共享的 `runTransaction`（补齐 `RELEASE ${sp}`）、`closeStatement`、`escapeLike`、`IDENTIFIER`、`quoteIdent` 与 PRAGMA 初始化。
- `src/drivers/shared/schema-helpers.ts` (新建): 统一 4 大驱动复用的 `validateQueryColumns`、`simpleHash`、`schemaTableName`、`safeIndexName`、`escapeLike` 等逻辑。
- `src/core/soft-delete.ts` (新建) 与 `src/core/table.ts`: 抽离软删除标记/恢复/过滤逻辑与微批刷盘适配器，合并 `find`/`findCursor`/`findRecords`/`findRecordsCursor` 重复路径与 `get`/`exists` 批处理直通检查。
- `src/drivers/postgres/dialect.ts`、`src/limiter/rate-limiter.ts`: 合并内部重复辅助函数。

## Dependencies
TASK-042

## Acceptance Criteria
1. `table.ts` 行数显著下降且逻辑清晰无重复分支；SQLite/Schema 驱动不再各自拷贝工具函数。
2. `pnpm exec tsc --noEmit --noUnusedLocals --noUnusedParameters`、`pnpm test`、`pnpm build` 100% 通过。

## Status
TODO
