# TASK-051: 查询下推 (`select`)、SQLite 事件循环让渡与查询诊断 (`explain`)

## Objective
将 `select` 字段投影从内存后置裁剪下推至数据库驱动层以减少宽文档网络传输与反序列化开销；为 SQLite `findCursor` 增加可选事件循环让渡保护；暴露 `table.explain(query)` 查询诊断接口。

## Scope
- `src/query/ast.ts`, `src/core/table.ts`: 在 `FindOptions` / `FindQuery` 扩展 `select?: string[]` 与 `yieldEvery?: number`（仅对内部下推传输结构生效）；新增 `table.explain(query?)`。
- `src/drivers/mongodb/mongodb-driver.ts`: `MongoDriver.find` / `findCursor` 在存在 `options.select` 时下推 `doc.<path>` MongoDB 字段投影，跳过完整 `value` 字符串回传并兼容模拟测试桩。
- `src/drivers/sqlite/sqlite-driver.ts`, `src/drivers/postgres/postgres-driver.ts`, `src/drivers/mysql/mysql-driver.ts`, `src/drivers/shared/schema-helpers.ts`: 针对 KV 宽文档支持安全的 `select` SQL 片段抽取与 JS 还原（精确区分缺失与 `null`），并仅将 `projectValue()` 作为语义兜底。
- `src/drivers/sqlite/sqlite-driver.ts`: `findCursor` 支持 `yieldEvery`（每 N 行 `await setImmediate` 让渡事件循环）。

## Allowed Files
`src/query/ast.ts`, `src/query/parser.ts`, `src/core/table.ts`, `src/drivers/types.ts`, `src/drivers/shared/schema-helpers.ts`, `src/drivers/sqlite/sqlite-driver.ts`, `src/drivers/postgres/postgres-driver.ts`, `src/drivers/mysql/mysql-driver.ts`, `src/drivers/mongodb/mongodb-driver.ts`, `test/unit/task051-pushdown-explain.test.ts`

## Dependencies
TASK-050

## Acceptance Criteria
1. MongoDB/SQLite/PG/MySQL 对携带 `select` 的 `find`/`findCursor` 仅提取必要字段，且缺失字段、`null`、嵌套路径与软删除过滤语义 100% 一致。
2. SQLite `findCursor({ yieldEvery })` 在大扫描下周期让渡事件循环，不阻塞并发定时器。
3. `table.explain(query)` 准确返回后端、Query Cache 启用情况、批处理待刷计数、下推投影、物理列命中与是否使用 Keyset 游标。

## Verification Commands
- `pnpm exec tsc --noEmit --noUnusedLocals --noUnusedParameters`
- `pnpm test`

## Status
DONE
