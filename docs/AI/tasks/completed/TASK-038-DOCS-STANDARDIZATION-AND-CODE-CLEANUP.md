# TASK-038: 文档全量规范优化与代码冗余清理 (DOCS-STANDARDIZATION-AND-CODE-CLEANUP)

> 状态：**DONE**  
> 归属里程碑：M3+ (生产就绪与生态演进)  
> 责任文件范围：`README.md`, `docs/SPEC.md`, `docs/ARCHITECTURE.md`, `docs/AI/GOAL.md`, `docs/AI/TASK_INDEX.md`, `docs/AI/SESSION_STATE.md`, `src/*`, `test/*`

---

## 1. 目标与背景

随着 KVDB SDK 历经多轮迭代演进（从 M1 基础 KV 到 M2 动态多键，再到 M3 分布式锁、限流器、幂等性、队列、微批聚合、软删除、PubSub、Blob、Metrics、Keyv 适配器与 Node 26 适配），系统累积了若干文档陈旧、编号冲突与代码冗余问题：
1. **文档规范与一致性**：
   - `README.md` 缺少对 Redis、MySQL 支持的说明，缺失众多高级扩展功能的示例，安装与 CI 说明陈旧。
   - `docs/SPEC.md` 中第 13 节存在重复编号冲突（微批聚合也是第 13 节），导致后续章节混乱；且第 13 节中声明 "Redis / MySQL 不在 v1 范围"，与已实现的现实脱节。
   - `docs/ARCHITECTURE.md` 架构图与模块目录图缺少 `queue/`, `lock/`, `limiter/`, `idempotency/`, `schedule/`, `adapters/`, `pubsub/`, `blob/`, `metrics/` 等新子系统，Driver 接口 provider 缺少 redis/mysql。
   - `docs/AI/GOAL.md`、`docs/AI/TASK_INDEX.md` 与 `docs/AI/SESSION_STATE.md` 存在状态未同步、重复标题编号、任务清单丢失等历史遗留问题。
2. **代码冗余与无用代码清理**：
   - `src/core/table.ts` 中的 `canonicalQueryString` 与 `sortObject` 重复实现了 `src/core/serializer.ts` 中的 `stableStringify`。
   - 各模块与驱动存在多处无用引用、未使用私有属性与未使用的解构变量（`tsc --noEmit --noUnusedLocals --noUnusedParameters` 可查出 31 处）。

---

## 2. 详细改造范围

### 2.1 文档规范化与对齐
1. `README.md`：
   - 补全支持的 5 大数据库列表（SQLite, PostgreSQL, MongoDB, Redis, MySQL）。
   - 补齐 peerDependencies 安装指南（添加 `ioredis`, `mysql2`）。
   - 增补高级开发者扩展功能特性介绍与代码范式。
   - 修正测试与状态描述（反映已支持的跨驱动合规验证环境）。
2. `docs/SPEC.md`：
   - 修正章节序号冲突：将 Auto-Batch 重编号为 §17，并将后续章节（分布式锁、数值计算、限流、幂等、Cron、Keyv、软删除、PubSub、Blob、Metrics）统一重编号为 §18 ~ §27。
   - 更新第 13 节非目标内容，说明 Redis 与 MySQL 已在 M3 正式支持。
3. `docs/ARCHITECTURE.md`：
   - 架构拓扑图中补齐 Redis 与 MySQL 驱动。
   - 更新认知目录树，补齐全部子系统。
   - 更新模块职责表与驱动契约定义。
4. `docs/AI/GOAL.md`、`docs/AI/TASK_INDEX.md`、`docs/AI/SESSION_STATE.md`：
   - 彻底梳理并修正任务状态、消除重复标题编号、同步当前真实进度与测试数据。

### 2.2 代码冗余与死代码清理
1. `src/core/table.ts`：以 `stableStringify` 替换重复的 `canonicalQueryString` / `sortObject`。
2. `src/` 核心与驱动层清理：
   - `src/core/kvdb.ts`：移除未使用的 `MetricHook` 类型引用。
   - `src/drivers/types.ts`：移除未使用的 `PhysicalRecord` 引用；标记泛型占位 `_Value`。
   - `src/drivers/mysql/mysql-driver.ts`：清理未使用的 AST 求值器、序列化器与连接错误类引用。
   - `src/drivers/redis/redis-driver.ts`：移除未使用的 `UpdateResult` 引用。
   - `src/drivers/sqlite/sqlite-driver.ts`：移除 `delete()` 中未使用的局部变量 `pk`。
   - `src/drivers/mongodb/mongodb-driver.ts`：移除 `MongoSchemaTable` 中未使用的 `db` 字段。
   - `src/lock/lock.ts`：移除未使用的 `this.db` 属性。
   - `src/pubsub/pubsub.ts`：移除未使用的 `this.db` 属性。
3. `test/` 测试用例清理：
   - 清理所有测试文件中未使用的 `import` 与局部变量，使 `tsc --noEmit --noUnusedLocals --noUnusedParameters` 达到 0 警告、0 错误。

---

## 3. 验收标准

1. `tsc --noEmit --noUnusedLocals --noUnusedParameters` 严格类型检查 0 错误通过。
2. `pnpm typecheck` 0 错误通过。
3. `pnpm build` 双格式产物成功编译构建。
4. `pnpm test` 311 项自动化测试 100% 绿灯。
5. `pnpm examples` 26 个实战示例 100% 正常运行。
6. 全量文档结构统一、编号严谨、无陈旧信息。
