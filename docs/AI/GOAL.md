# GOAL.md — KVDB SDK 核心目标与演化路线

> 本文件是项目的总目标与长期规划事实来源（Source of Truth）。
> 任何功能扩展与架构调整均需对齐本文档设定的目标与边界。

---

## 1. 项目定位与核心愿景

**KVDB SDK** 是一个面向 Node.js 的 **AI 友好、易用、生产可用且可靠** 的多驱动 Key-Value 与轻量物理 Schema Database SDK。

> 定位边界：**不试图替代成熟的专用基础设施**（强关系与多表 JOIN 用 Drizzle/Prisma/Kysely；大规模分布式队列用 BullMQ/Temporal；超高吞吐缓存与锁集群用专业 Redis 集群）。它瞄准的是“**零外部基础设施起步、认知负担低、默认安全可靠、可平滑切换 5 大后端**”的应用层甜蜜区。

### 核心定位

- **统一数据接口**：提供直观的 `KVDB.open(url)` 与 `db.table("name")` 操作门面，抹平底层 5 大数据库差异（SQLite 原生 `node:sqlite`、PostgreSQL、MySQL、MongoDB、Redis）。
- **双层契约分离**：
  - 最低层 `KVStore`：针对缓存与极简 KV 存储，提供纯粹的键值存取能力。
  - 富层 `Driver`：提供多后端 JSON 查询、前缀扫描、物理列映射、索引管理和原生能力暴露。
- **动态多键（Multi-Key）与原生索引**：
  - 突破传统 KV 仅支持单主键字符串的限制，支持一条记录定义多个不同类型的检索键（如数值型主键、二级键、哈希、状态等）。
  - 支持随时动态增加检索 Key，底层自动完成物理列演进与单列/复合 B-Tree 索引创建。
  - 搜索直接命中检索 Key，享受底层数据库原生索引加速；`value` 作为纯净载荷（Payload）高效持久化，免除在深层 JSON 内部低效模糊扫描。
- **独立 Cache 子系统**：
  - 分层存储架构（Memory / SQLite-Memory / SQLite-File）。
  - 提供 `wrap()` 引擎与 Stale-While-Revalidate (SWR) 刷新支持。
- **现代化装饰器与插件**：
  - 基于 TC39 标准装饰器（TypeScript 5.x 原生），提供声明式缓存能力（`@Cacheable`、`@CacheClear`）。
  - 基于洋葱模型的 Plugin / Hook 运行时，方便拦截与链路追踪。
- **自动化运维**：
  - 基于 `unref` 定时器的后台 TTL 自动清理。
  - 基于查询模式分析的自动索引建议与可选自动创建（Opt-in）。

---

## 2. 演进里程碑 (Milestones)

### Milestone 1: 核心 KV 存储与基础驱动架构 (已完成 ✅)
- [x] 工程脚手架与 TypeScript 5.8 + ESM/CJS 双产物配置
- [x] 核心契约抽象（`KVStore`、`Driver`、`capabilities`、错误分级体系）
- [x] Canonical JSON 序列化器与命名空间 key 解析
- [x] 独立 Cache 子系统（MemoryStore、SqliteStore、分层 Fallback、SWR wrap）
- [x] 统一查询 AST 解析器与 SQLite Dialect 查询下降
- [x] SQLite 驱动实现（已于 `TASK-039` 迁移至零依赖原生 `node:sqlite`）
- [x] PostgreSQL 与 MongoDB 驱动实现（已于 Docker 实库完成合规验证）
- [x] TC39 标准装饰器实现与参数稳定序列化
- [x] 插件/钩子运行时系统
- [x] 基础单测套件与跨后端驱动合规套件骨架

### Milestone 2: 动态多键（Multi-Key）与原生索引架构 (已完成 ✅)
- [x] 动态多键契约与类型定义（`primaryKey` 声明、二级检索键声明、多类型支持）
- [x] 动态 Key 扩展与物理表自动演进机制（支持随时增键与幂等创建索引）
- [x] SQLite 动态多键驱动实现（支持数值/字符串主键、物理二级键、复合 B-Tree 索引）
- [x] PostgreSQL 动态多键驱动实现（多键映射与复合索引加速）
- [x] MongoDB 动态多键与顶级字段复合索引实现
- [x] Table API 升级（主键点查、二级键点查 `getBy`、直连物理 Key 索引查询）
- [x] 跨后端真实多键合规测试套件（SQLite / PG / Mongo）
- [x] 动态多键实战示例与发布验证（`examples/16-dynamic-multi-keys.ts`）
- [x] 全面安全/性能/逻辑审计与生产级修复（TASK-023-AUDIT, TASK-025）

### Milestone 3: 生产级验证与高级功能扩展 (已完成 ✅)
- [x] 高性能微批处理与写聚合子系统（Auto Batch & Write Coalescing，TASK-029 & TASK-030）
- [x] 生产级可靠任务队列子系统 (Queue Subsystem：原子租约、Visibility Timeout、指数退避重试、死信队列、全托管 Worker，TASK-028-QUEUE)
- [x] 查询级缓存（Query Cache：`find()` 结果缓存与写入自动失效，TASK-024）
- [x] 缓存前缀清理能力（`Cache.deleteByPrefix`，让 `Table.clear()` 级联清空对应缓存，TASK-025-CACHE）
- [x] 在 Docker / 真实环境中完成全驱动端到端合规验证与自动化脚本（TASK-026）
- [x] 扩展后端支持：Redis 与 MySQL 驱动适配器（TASK-027）
- [x] 全面安全与性能加固（TASK-031-SECURITY-PERF-HARDENING）
- [x] 生产就绪度审计与工业级生产加固（TASK-032-PRODUCTION-READY）
- [x] 生产环境深度缺陷修复（TASK-033-PRODUCTION-AUDIT-REMEDIATION）
- [x] 生产高可用与性能升级（TASK-034-PRODUCTION-HARDENING-UPGRADE）
- [x] 全数据库通用开发者扩展（分布式锁、滑动窗口限流、原子数值增减、幂等守护、分布式 Cron、Keyv 适配器，TASK-035）
- [x] 中长期高价值进阶功能落地（逻辑软删除、跨实例 Pub/Sub、分块流式 Blob、APM 链路指标，TASK-036）
- [x] Node.js 26 生态适配与全面安全/并发审计加固（`TASK-037`、`TASK-040` ~ `TASK-047`）
- [x] 文档规范化与代码冗余清理（`TASK-038`、`TASK-043`）
- [x] 彻底迁移至 Node.js 内置原生 `node:sqlite` 并移除 `better-sqlite3`（`TASK-039`）

### Milestone 4 ~ 12: 生产级成熟度、v1.0.0 统一契约与全面重构 (已完成 ✅)
- [x] 跨 5 引擎（SQLite / PG 18 / MySQL 8.4 / MongoDB 8 / Redis 8）实库合规与 CI（`TASK-042` ~ `TASK-054`）
- [x] 显式事务 `db.transaction`、投影下推 `select`、`explain()`、Keyset 游标、`$all`/`$size`、Redis Lua 1-RTT 与原生 Pub/Sub（`TASK-047` ~ `TASK-058`）
- [x] 零配置 `KVDB.open`、`Symbol.asyncDispose`、`defineSchema`、高频 DX 原语与 Multi-Key `path` 自动同步 / `insert()`（`TASK-064` ~ `TASK-070`）
- [x] 全面深度审计修复、认知拆分（`table-read`/`table-write`/`table-delete`/`queue-schedule`/`queue-admin`/`sql-cursor`/`sql-driver-utils`）、`any` 清零（116 → 6）、字符串哨兵清零（12 → 0）（`TASK-071` ~ `TASK-072`）
- [x] **v1.0.0 大版本跨越**：彻底移除对外 `columns` 兼容别名，全面统一 `keys`，修复 MySQL 显式 JSON `null` 语义（`TASK-073`）
- [x] **v2.0.0 安全优先与零历史包袱加固**：默认开启已加固的 `adaptive` `autoBatch` 与 `close()` 报错透传、`set(k, undefined)` 显式报错、外部 `Cache` 所有权隔离、懒加载 `node:sqlite`、全驱动死锁修复、扩展组件生产保障（详见 `CHANGELOG.md`）


---

## 3. 验收基准与非目标

### 验收基准
1. **真实数据库验证**：任何声明完成的驱动，必须在真实数据库（无 Mock）上通过驱动合规套件测试。
2. **渐进可扩展**：添加新后端驱动只需实现 `Driver` 契约与 AST Visitor，不侵入核心 Core 逻辑。
3. **严格向后兼容**：所有普通 KV 接口行为不受 Schema Table 升级影响；所有公开 API 变动有明确版本演进说明。

### 非目标 (Non-Goals)
- 不试图替代成熟的专用方案：不做强关系 ORM / 多表 JOIN（请用 Drizzle/Prisma/Kysely），不做大规模分布式编排队列集群（请用 BullMQ/Temporal），不做专业分布式缓存集群。
- 不自己造连接池轮子（透传各后端成熟连接池，如 `pg.Pool`、`MongoClient`）。
- 不把底层降级为最低公分母（通过 `capabilities` 和 `raw()` 逃生通道保留各数据库独特能力）。
- 不在数据写入路径进行隐式 DDL / 自动改表（所有结构变更走显式迁移）。
- 不使用正在废弃的旧版 TypeScript `experimentalDecorators`。
