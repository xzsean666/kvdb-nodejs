# TASK-054: 多驱动对比基准、Docker 5 引擎合规 CI 矩阵与全量实测验证

## Objective
建设 5 大数据库容器化一站式合规测试与 CI 工作流，扩展多驱动对比基准脚本，并在本地 Docker 真实数据库（PG 18 / MySQL 8.4 / Mongo 8 / Redis 8 / Node SQLite）完成全量测试零跳过验证。

## Scope
- `docker-compose.test.yml`: 编排 PG 18 (`5433`)、MySQL 8.4 (`3307`)、Mongo 8 (`27018`)、Redis 8 (`6380`) 测试环境，端口与 `scripts/run-docker-compliance.sh` 精确对齐。
- `.github/workflows/ci.yml`: 自动化执行 `typecheck`、`build`、全单测与 5 驱动 Docker 合规测试。
- `bench/bench-drivers.ts`, `package.json`: 新增 `pnpm bench:drivers`，自动检测 SQLite 与可选 `KVDB_TEST_*_URL` 环境变量对比多后端读写与查询吞吐。
- `docs/*`: 更新 `SPEC.md`、`BUILD.md`、`DECISIONS.md`、`TASK_INDEX.md`、`SESSION_STATE.md`。

## Allowed Files
`docker-compose.test.yml`, `.github/workflows/ci.yml`, `bench/bench-drivers.ts`, `package.json`, `docs/*`

## Dependencies
TASK-053

## Acceptance Criteria
1. 启动 `docker-compose.test.yml` 后，46 个测试文件（含 PG 18、MySQL 8.4、Mongo 8、Redis 8、SQLite 合规与 PG E2E）实现 **0 跳过、100% 全绿通过**。
2. `pnpm bench`、`pnpm bench:drivers`、`pnpm build`、`pnpm examples` 与严格 `tsc` 全部通过。
3. 测试完毕清理临时容器，不留孤立进程。

## Verification Commands
- `pnpm exec tsc --noEmit --noUnusedLocals --noUnusedParameters`
- `pnpm build`
- `docker compose -f docker-compose.test.yml up -d --wait`
- `KVDB_TEST_PG_URL=... KVDB_TEST_MYSQL_URL=... KVDB_TEST_MONGO_URL=... KVDB_TEST_REDIS_URL=... pnpm test`
- `KVDB_TEST_PG_URL=... KVDB_TEST_MYSQL_URL=... KVDB_TEST_MONGO_URL=... KVDB_TEST_REDIS_URL=... pnpm bench:drivers`
- `pnpm examples`
- `docker compose -f docker-compose.test.yml down -v`

## Status
DONE
