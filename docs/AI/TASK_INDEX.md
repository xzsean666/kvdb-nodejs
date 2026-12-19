# TASK_INDEX.md — 全局任务索引与状态跟踪

> 本文件是所有开发任务的中心索引。
> 任务状态遵循：`TODO` -> `IN_PROGRESS` -> `REVIEW` -> `DONE`（或 `BLOCKED`）。
> 任何单个会话仅允许聚焦并执行一个依赖已满足的任务。

---

## 1. 任务全局汇总

| Task ID | 任务名称 | 里程碑 | 状态 | 依赖 | 责任文件范围 |
|---|---|---|---|---|---|
| **TASK-001** | 工程脚手架与构建配置 | M1 | **DONE** | None | `package.json`, `tsconfig.json`, `tsup.config.ts`, `vitest.config.ts` |
| **TASK-002** | 核心契约与能力标志抽象 | M1 | **DONE** | TASK-001 | `src/drivers/types.ts`, `src/cache/types.ts`, `src/core/errors.ts` |
| **TASK-003** | 序列化器、Key 工具与 TTL 助手 | M1 | **DONE** | TASK-002 | `src/core/serializer.ts`, `src/core/key.ts`, `src/core/expiry.ts` |
| **TASK-004** | 独立 Cache 子系统与 SWR 引擎 | M1 | **DONE** | TASK-002 | `src/cache/*` |
| **TASK-005** | 统一查询 AST、解析器与 SQL 编译器 | M1 | **DONE** | TASK-002 | `src/query/*` |
| **TASK-006** | SQLite 基础 KV 驱动实现 | M1 | **DONE** | TASK-002..005 | `src/drivers/sqlite/*` |
| **TASK-007** | 核心门面 API (KVDB 与 Table) | M1 | **DONE** | TASK-006 | `src/core/kvdb.ts`, `src/core/table.ts`, `src/index.ts` |
| **TASK-008** | 跨后端合规测试套件基础 | M1 | **DONE** | TASK-007 | `test/compliance/*` |
| **TASK-009** | PostgreSQL 基础 KV 驱动实现 | M1 | **DONE** | TASK-007 | `src/drivers/postgres/*` |
| **TASK-010** | MongoDB 基础 KV 驱动实现 | M1 | **DONE** | TASK-007 | `src/drivers/mongodb/*` |
| **TASK-011** | SQLite Cache 存储后端适配 | M1 | **DONE** | TASK-004, 006 | `src/cache/stores/sqlite-store.ts` |
| **TASK-012** | TC39 标准装饰器实现 | M1 | **DONE** | TASK-004 | `src/decorators/*` |
| **TASK-013** | 插件与钩子运行时 | M1 | **DONE** | TASK-007 | `src/plugins/*` |
| **TASK-014** | 后台 TTL 清理与自动索引建议引擎 | M1 | **DONE** | TASK-007 | `src/core/auto-index.ts`, `src/core/kvdb.ts` |
| **TASK-015** | 动态多键（Multi-Key）契约与类型定义 | M2 | **DONE** | TASK-002 | `src/core/table-schema.ts`, `src/core/errors.ts` |
| **TASK-016** | 动态 Key 扩展与物理表自动演进机制 | M2 | **DONE** | TASK-015 | `src/core/table-schema.ts`, `src/core/table.ts` |
| **TASK-017** | SQLite 动态多键存储与索引驱动实现 | M2 | **DONE** | TASK-015, 016 | `src/drivers/sqlite/*` |
| **TASK-018** | PostgreSQL 动态多键存储与索引驱动实现 | M2 | **DONE** | TASK-015..017 | `src/drivers/postgres/*` |
| **TASK-019** | MongoDB 动态多键与复合索引驱动实现 | M2 | **DONE** | TASK-015..017 | `src/drivers/mongodb/*` |
| **TASK-020** | Table API 多键统一点查与索引直连查询 | M2 | **DONE** | TASK-015..017 | `src/core/table.ts`, `src/query/*` |
| **TASK-021** | 跨后端动态多键与索引合规测试套件 | M2 | **DONE** | TASK-017..020 | `test/compliance/multikey-compliance.ts` |
| **TASK-022** | 动态多键使用规范、示例与文档发布 | M2 | **DONE** | TASK-021 | `docs/SPEC.md`, `examples/*` |
| **TASK-023-AUDIT** | 全面安全/性能/逻辑审计与生产级修复及文档升级 | M2+ | **DONE** | TASK-022 | `src/*`, `test/unit/audit-*`, `docs/*` |
| **TASK-025-DEEP-AUDIT-HARDENING** | 全面安全漏洞修复与极端性能瓶颈突破 | M2+ | **DONE** | TASK-023-AUDIT | `src/*`, `test/unit/*` |
| **TASK-024** | 查询结果缓存 (Query Cache + Write Invalidation) | M3 | **DONE** | TASK-020 | `src/core/table.ts`, `src/cache/*` |
| **TASK-025-CACHE** | Cache 前缀清理能力 (deleteByPrefix) | M3 | **DONE** | TASK-004 | `src/cache/*` |
| **TASK-026** | PostgreSQL 与 MongoDB 真实 Docker 环境合规验证 | M3 | **DONE** | TASK-008, 021 | `test/compliance/*` |
| **TASK-027** | Redis 与 MySQL 驱动扩展与全生态合规 | M3 | **DONE** | TASK-007 | `src/drivers/*`, `src/cache/*`, `src/query/*` |
| **TASK-028-QUEUE** | 生产级可靠任务队列子系统 (Queue Subsystem) | M3 | **DONE** | TASK-020 | `src/queue/*`, `src/core/kvdb.ts` |
| **TASK-029-AUTO-BATCH** | 高性能微批处理与写聚合子系统 (Auto Batch & Write Coalescing) | M3 | **DONE** | TASK-020 | `src/core/batcher.ts`, `src/core/table.ts`, `src/core/kvdb.ts`, `src/drivers/*` |
| **TASK-031-SECURITY-PERF-HARDENING** | 全面安全漏洞修复与架构性能深度优化 | M3 | **DONE** | TASK-029-AUTO-BATCH | `src/*`, `test/unit/*` |
| **TASK-032-PRODUCTION-READY** | 生产就绪度深度审计与工业级生产加固 | M3 | **DONE** | TASK-031-SECURITY-PERF-HARDENING | `src/*`, `test/*`, `package.json` |
| **TASK-033-PRODUCTION-AUDIT-REMEDIATION** | 生产环境深度缺陷与短板全量加固 | M3+ | **DONE** | TASK-032-PRODUCTION-READY | `src/*`, `test/*`, `package.json` |
| **TASK-034-PRODUCTION-HARDENING-UPGRADE** | 生产缺陷全面修复与高可用性能升级 | M3+ | **DONE** | TASK-033-PRODUCTION-AUDIT-REMEDIATION | `src/*`, `test/*`, `docs/*` |
| **TASK-035-UNIVERSAL-DEVELOPER-EXTENSIONS** | 全数据库通用的高频高价值开发者功能模块扩展 | M3+ | **DONE** | TASK-034-PRODUCTION-HARDENING-UPGRADE | `src/lock/*`, `src/limiter/*`, `src/idempotency/*`, `src/schedule/*`, `src/adapters/*`, `src/core/*` |
| **TASK-036-ADVANCED-PRODUCTIVITY-EXTENSIONS** | 中长期高价值进阶功能落地 (软删除、PubSub、分块Blob、可观测性) | M3+ | **DONE** | TASK-035-UNIVERSAL-DEVELOPER-EXTENSIONS | `src/core/*`, `src/pubsub/*`, `src/blob/*`, `src/metrics/*`, `docs/*` |
| **TASK-037-NODE26-AND-PRODUCTION-AUDIT-OPTIMIZATIONS** | Node.js 26 生态升级与生产审计优化全量落地 | M3+ | **DONE** | TASK-036-ADVANCED-PRODUCTIVITY-EXTENSIONS | `package.json`, `src/core/*`, `src/pubsub/*`, `src/blob/*`, `test/unit/*` |
| **TASK-038-DOCS-STANDARDIZATION-AND-CODE-CLEANUP** | 文档全量规范优化与代码冗余清理 | M3+ | **DONE** | TASK-037-NODE26-AND-PRODUCTION-AUDIT-OPTIMIZATIONS | `README.md`, `docs/*`, `src/*`, `test/*` |
| **TASK-039-MIGRATE-TO-NODE-SQLITE** | 彻底迁移至 Node.js 内置原生 node:sqlite 并移除 better-sqlite3 | M3+ | **DONE** | TASK-038-DOCS-STANDARDIZATION-AND-CODE-CLEANUP | `src/drivers/sqlite/*`, `src/cache/*`, `package.json`, `test/*` |
| **TASK-040-SECURITY-PERFORMANCE-AUDIT** | 全栈安全防原型污染与原生 Statement 生命周期审计加固 | M3+ | **DONE** | TASK-039-MIGRATE-TO-NODE-SQLITE | `src/drivers/sqlite/*`, `src/cache/*`, `src/query/*`, `test/*` |
| **TASK-041-DEEP-PERFORMANCE-AND-STREAMING-OPTIMIZATIONS** | 引擎级性能极限调优、大数据流式游标与基准看板建设 | M3+ | **DONE** | TASK-040-SECURITY-PERFORMANCE-AUDIT | `src/drivers/*`, `src/core/*`, `bench/*`, `package.json`, `test/*` |
| **TASK-042** | 安全漏洞与高并发原子性 P0 加固 | M4 | **DONE** | TASK-041 | `src/drivers/*`, `src/query/*`, `src/lock/*`, `src/idempotency/*`, `src/limiter/*`, `src/queue/*`, `src/decorators/*`, `src/core/*` |
| **TASK-043** | 代码冗余消除与核心模块重构 | M4 | **DONE** | TASK-042 | `src/drivers/sqlite/*`, `src/drivers/shared/*`, `src/core/*` |
| **TASK-044** | 核心语义一致性与可靠性修复 | M4 | **DONE** | TASK-043 | `src/core/*`, `src/cache/*`, `src/query/*`, `src/schedule/*`, `src/plugins/*`, `src/adapters/*` |
| **TASK-045** | 最新数据库版本适配与全驱动真流式性能升级 | M4 | **DONE** | TASK-044 | `src/drivers/*`, `src/metrics/*`, `src/cache/stores/*` |
| **TASK-046** | 低性价比功能精简加固与全驱动 Docker 真实合规验证 | M4 | **DONE** | TASK-045 | `src/pubsub/*`, `src/blob/*`, `src/core/auto-index.ts`, `test/compliance/*`, `docs/*` |
| **TASK-047** | P0 安全漏洞、内部表隔离与并发原子性加固 | M5 | **DONE** | TASK-046 | `src/drivers/*`, `src/core/*`, `src/query/*`, `src/lock/*`, `src/idempotency/*`, `src/limiter/*` |
| **TASK-048** | 序列化、缓存与微批写热路径性能优化 | M5 | **DONE** | TASK-047 | `src/core/table.ts`, `src/core/batcher.ts`, `src/cache/*`, `bench/bench-core.ts` |
| **TASK-049** | 全驱动真流式游标、MySQL/PG 性能对齐与 PubSub/Blob 升级 | M5 | **DONE** | TASK-048 | `src/drivers/*`, `src/pubsub/*`, `src/blob/*`, `src/core/table.ts` |
| **TASK-050** | 核心功能补全、语义对齐与文档收口 | M5 | **DONE** | TASK-049 | `src/core/*`, `src/query/*`, `src/queue/*`, `src/drivers/*`, `docs/*` |
| **TASK-051** | 查询下推 (`select`)、SQLite 事件循环让渡与 `explain` | M6 | **DONE** | TASK-050 | `src/query/*`, `src/core/table.ts`, `src/drivers/*` |
| **TASK-052** | 排序复合 Keyset 游标、自适应 WriteBatcher 与 Blob 管道 | M6 | **DONE** | TASK-051 | `src/drivers/postgres/*`, `src/drivers/mysql/*`, `src/core/batcher.ts`, `src/blob/*` |
| **TASK-053** | 数组 `$all`/`$size` 操作符与 Redis 原生 Lua 快路径 | M6 | **DONE** | TASK-052 | `src/query/*`, `src/drivers/*`, `src/lock/*`, `src/limiter/*` |
| **TASK-054** | 多驱动对比基准、Docker 5 引擎合规 CI 与全量实测验证 | M6 | **DONE** | TASK-053 | `docker-compose.test.yml`, `.github/workflows/ci.yml`, `bench/*`, `docs/*` |
| **TASK-055** | 数值 JSON 排序/Keyset 修复、原子软删除与 explain 校准 | M7 | **DONE** | TASK-054 | `src/query/*`, `src/drivers/*`, `src/core/table*`, `src/queue/queue.ts` |
| **TASK-056** | Redis 原生 Pub/Sub 与 SchemaTable/SoftDelete 批量热路径 | M7 | **DONE** | TASK-055 | `src/drivers/*`, `src/pubsub/pubsub.ts`, `src/core/table.ts` |
| **TASK-057** | Plugin Hooks 全路径对齐与核心/驱动认知模块化拆分 | M7 | **DONE** | TASK-056 | `src/core/table*.ts`, `src/drivers/*/*-schema-table.ts` |
| **TASK-058** | 子路径导出、工具链修复、文档/示例同步与全量回归验证 | M7 | **DONE** | TASK-057 | `package.json`, `tsup.config.ts`, `README.md`, `docs/*`, `examples/*`, `test/*` |
| **TASK-059** | 查询解析/ReDoS/类型比较/投影与序列化软删除安全修复 | M8 | **DONE** | TASK-058 | `src/query/*`, `src/core/soft-delete.ts`, `src/core/expiry.ts`, `src/core/serializer.ts`, `src/drivers/mongodb/compiler.ts` |
| **TASK-060** | Core、WriteBatcher、Cache、KVDB 与 TC39 Decorators 并发一致性修复 | M8 | **DONE** | TASK-059 | `src/core/*`, `src/cache/*`, `src/decorators/*` |
| **TASK-061** | 五大驱动与物理 SchemaTable 事务隔离、批处理分块与协议边界修复 | M8 | **DONE** | TASK-060 | `src/drivers/*` |
| **TASK-062** | Queue、Worker、Blob、Lock、RateLimiter、Idempotency 与 PubSub 子系统修复 | M8 | **DONE** | TASK-061 | `src/queue/*`, `src/blob/*`, `src/lock/*`, `src/limiter/*`, `src/idempotency/*`, `src/pubsub/*` |
| **TASK-063** | 全面审计修复回归测试、AI 状态交接与 5 引擎实库验证 | M8 | **DONE** | TASK-062 | `test/unit/audit-regression-drivers-subsystems.test.ts`, `docs/AI/*` |
| **TASK-064** | 零配置连接 `KVDB.open`、`Symbol.asyncDispose`、错误增强、自省与慢查询监控 | M9 | **DONE** | TASK-063 | `src/core/kvdb.ts`, `src/core/errors.ts`, `src/lock/*`, `src/pubsub/*`, `src/metrics/*`, `src/index.ts` |
| **TASK-065** | `defineSchema` 类型推导、`getOrSet` 单飞防击穿、`findOne`/`setIfAbsent`/`patch`/`getOrThrow` | M9 | **DONE** | TASK-064 | `src/core/table-schema.ts`, `src/core/table.ts`, `src/core/kvdb.ts`, `src/index.ts` |
| **TASK-066** | 批量/流式与诊断增强 (`paginate`/`scan`/`keys`/`updateMany`/`updateWhere`/`deleteWhere`/`getBlobStream`/`explain`) | M9 | **DONE** | TASK-065 | `src/core/table.ts`, `src/core/table-query.ts` |
| **TASK-067** | Milestone 9 单元测试、生产示例与 5 引擎全量回归验证 | M9 | **DONE** | TASK-066 | `test/unit/production-dx-ergonomics.test.ts`, `examples/27-production-dx-ergonomics.ts`, `docs/AI/*` |
| **TASK-068** | Multi-Key `KeyDefinition.path` 与预编译 O(1) 自动键提取校验 | M10 | **DONE** | TASK-067 | `src/core/table-schema.ts`, `src/core/table-mutations.ts` |
| **TASK-069** | `Table` / `autoBatch` 全写入更新链路自动同步与 `insert()` | M10 | **DONE** | TASK-068 | `src/core/table.ts`, `src/core/table-batch.ts`, `src/core/batcher.ts`, `src/index.ts` |
| **TASK-070** | Multi-Key 自动同步单元测试与多引擎回归验证 | M10 | **DONE** | TASK-069 | `test/unit/multikey-autosync.test.ts`, `examples/27-production-dx-ergonomics.ts`, `docs/AI/*` |
| **TASK-071** | `table-cache`/`table-dx` 拆分、统一 `keys` 语义与严格 URL 校验 | M11 | **DONE** | TASK-070 | `src/core/*`, `src/drivers/*`, `src/query/parser.ts`, `test/unit/keys-unification-and-url-validation.test.ts`, `test/unit/skill-doctest.test.ts` |
| **TASK-072** | 全仓深度审计修复、Multi-Key 跨引擎一致性与安全并发加固 | M11 | **DONE** | TASK-071 | `src/*`, `test/unit/audit-regression-multikey-consistency.test.ts`, `docs/AI/*` |
| **TASK-073** | v1.0.0 大版本跨越：彻底移除 `columns` 别名统一 `keys` 与 MySQL JSON null 对齐 | M12 | **DONE** | TASK-072 | `package.json`, `src/core/table*.ts`, `src/query/parser.ts`, `src/drivers/*`, `src/queue/*`, `examples/*`, `test/*`, `docs/*` |

---

## 2. 状态流转总览

- **已完成 (DONE)**: TASK-001 ~ TASK-073 (共 73 项)
- **进行中 (IN_PROGRESS)**: 0 项
- **后续规划 (TODO)**: 0 项
- **待审查/验证中 (REVIEW)**: 0 项
- **已阻塞 (BLOCKED)**: 0 项

---

## 3. 当前主线执行链路

### 当前主线: Milestone 3+ (工业级生产就绪与高价值功能扩展)

- **Milestone 1**: 核心 KV 存储与基础驱动架构 (100% DONE)
- **Milestone 2**: 动态多键与物理索引架构 (100% DONE)
- **Milestone 3**:
  - [x] TASK-029-AUTO-BATCH: 高性能微批处理与写聚合子系统 (DONE)
  - [x] TASK-031-SECURITY-PERF-HARDENING: 全面安全漏洞修复与架构性能深度优化 (DONE)
  - [x] TASK-032-PRODUCTION-READY: 生产就绪度深度审计与工业级生产加固 (DONE)
  - [x] TASK-033-PRODUCTION-AUDIT-REMEDIATION: 生产环境深度缺陷与短板全量加固 (DONE)
  - [x] TASK-034-PRODUCTION-HARDENING-UPGRADE: 生产缺陷全面修复与高可用性能升级 (DONE)
  - [x] TASK-035-UNIVERSAL-DEVELOPER-EXTENSIONS: 全数据库通用的高频高价值开发者功能模块扩展 (DONE)
  - [x] TASK-036-ADVANCED-PRODUCTIVITY-EXTENSIONS: 中长期高价值进阶功能落地 (软删除、PubSub、分块Blob、可观测性) (DONE)
  - [x] TASK-037-NODE26-AND-PRODUCTION-AUDIT-OPTIMIZATIONS: Node.js 26 生态升级与生产审计优化全量落地 (DONE)
  - [x] TASK-038-DOCS-STANDARDIZATION-AND-CODE-CLEANUP: 文档全量规范优化与代码冗余清理 (DONE)


