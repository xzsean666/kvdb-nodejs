# TASK-050: 核心功能补全、语义对齐与文档收口

## Objective
暴露用户态显式事务 `db.transaction()`，扩展安全查询操作符与字段投影，对齐 Hook/`Table.watch` 事件触发及 Queue/Cron 健壮性，完成全仓文档与验证收口。

## Scope
- `src/drivers/types.ts`, `src/drivers/*/`, `src/core/kvdb.ts`, `src/core/table.ts`: 实现 `db.transaction(fn)` 跨键/表事务接口（SQLite/PG/MySQL/Mongo 原生支持，Redis 显式抛出 `KvdbUnsupportedError`）。
- `src/query/ast.ts`, `src/query/parser.ts`, `src/query/compiler.ts`, `src/query/evaluator.ts`, `src/drivers/mongodb/compiler.ts`: 安全增加 `$startsWith` / `$contains` / `$like`（转义参数化，无 ReDoS）及 `select` 字段投影支持。
- `src/core/table.ts`: 对齐 `Table.watch` 与生命周期钩子在 `update` / `setMany` / `deleteMany` / `delete` / `increment` 上的触发。
- `src/queue/queue.ts`: 修复 Cron 下次调度依赖 `ack` 导致丢任务断链，防止重复 `jobId` 静默覆盖已有运行中任务，补齐 `heartbeat` 租约过期检查。
- `docs/*`: 同步更新 `SPEC.md`、`DECISIONS.md`、`TASK_INDEX.md`、`SESSION_STATE.md`。

## Allowed Files
`src/drivers/types.ts`, `src/drivers/*`, `src/core/kvdb.ts`, `src/core/table.ts`, `src/query/*`, `src/queue/queue.ts`, `src/index.ts`, `docs/*`, `test/unit/task050-transactions-query-queue.test.ts`

## Dependencies
TASK-049

## Acceptance Criteria
1. `db.transaction()` 在支持事务的后端上保证原子提交与异常自动回滚，在不支持后端明确报 `KvdbUnsupportedError`。
2. `$startsWith` / `$contains` / `$like` 与 `select` 投影在各后端语义一致且通过 SQL/Mongo 注入防线。
3. `Table.watch` 完整捕获 `set`/`update`/`increment`/`delete`/`setMany`/`deleteMany` 变更。
4. Cron 调度在任务启动/排空边界不会因单次丢任务断链；重复 `jobId` 默认保护不覆盖活跃任务。
5. `tsc --noEmit --noUnusedLocals --noUnusedParameters`、`pnpm build`、`pnpm test`、`pnpm examples`、`pnpm bench` 全部通过。

## Verification Commands
- `pnpm exec tsc --noEmit --noUnusedLocals --noUnusedParameters`
- `pnpm build`
- `pnpm test`
- `pnpm examples`
- `pnpm bench`

## Status
DONE
