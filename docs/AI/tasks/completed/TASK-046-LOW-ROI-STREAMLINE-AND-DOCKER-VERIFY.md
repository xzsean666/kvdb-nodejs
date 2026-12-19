# TASK-046: 低性价比功能精简加固与全驱动 Docker 真实合规验证

## Objective
按“精简保留、保持公开 API 兼容、移除低效/高危行为”原则收口 `PubSub` / `Blob` / `AutoIndex`，并使用最新数据库 Docker 镜像跑通全套 `test/compliance` 真实数据库合规验证。

## Scope
- `src/pubsub/pubsub.ts`: 进程内 `watch()` 保留毫秒级 `EventEmitter`；跨实例轮询改为防重叠并发锁、游标去重防同毫秒丢消息、默认安全间隔并支持显式关闭/配置；Redis 下可选原生 PubSub 或安全降级。
- `src/blob/blob.ts`: 引入写入版本前缀隔离、覆盖清理旧分片、分片并发限流（concurrency=4）、严格校验 `chunkSize`/`maxBlobSize`/`totalChunks`、禁止与 `softDelete` 混用损坏数据。
- `src/core/auto-index.ts` & `src/query/paths.ts`: 去重单次查询路径计数、失败允许重试、忽略内部表及无索引能力驱动。
- Docker 真实库验证：拉起最新版 `postgres:18` (或最新可用)、`mysql:9` (或 `8.4`)、`mongo:8`、 `redis:8` 容器，运行 `scripts/run-docker-compliance.sh` 全量合规测试，随后清理临时容器并更新 `docs/AI/SESSION_STATE.md` 与 `docs/AI/DECISIONS.md`。

## Dependencies
TASK-045

## Acceptance Criteria
1. 全量本地单测、示例、构建、严格 TS 检查 100% 通过。
2. 5 大驱动真实数据库合规测试（SQLite / PostgreSQL / MySQL / MongoDB / Redis）100% 通过。
3. 文档与 `SESSION_STATE.md` 更新完毕。

## Status
TODO
