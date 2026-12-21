# SESSION_STATE.md — 当前工程会话状态与跨 Session 交接

> 本文件是跨 AI 会话恢复的直接事实来源。
> 每次会话开始时**必须首先读取本文件**，每次会话结束前**必须更新本文件**。

---

## 1. 核心状态概要

- **当前 Goal**: v2.0.0 — 零历史包袱、数据安全优先、全组件生产可靠性加固（默认开启已加固的 `autoBatch` 且关键表支持 `autoBatch: false`、`close()` 不吞 flush 错误、`set(k, undefined)` 显式报错、外部 `Cache` 所有权隔离、懒加载 `node:sqlite`、全驱动死锁修复、扩展组件生产保障）
- **当前 Task**: `TASK-001` ~ `TASK-073` + v2.0.0 全面审计与加固全部完成
- **当前状态**: **DONE**（`package.json` 已升级至 `2.0.0`；`pnpm lint` 0 错误；`pnpm build` 无顶层 `node:sqlite`；`pnpm test` 本地实测 **54 passed / 6 skipped（60 个测试文件）、478 passed / 54 skipped（532 用例）**；27/27 示例通过）

---

## 2. 本次阶段交付清单 (`TASK-072` 全面审计修复)

### 核心层与公共模块
- [kvdb.ts](file:///ssd0/git/kvdb-nodejs/src/core/kvdb.ts)：`alterTable()` 打开未缓存表前先探测注册表 schema，避免污染 `tableCache` 为无 schema KV 表。
- [table.ts](file:///ssd0/git/kvdb-nodejs/src/core/table.ts) & [table-dx.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-dx.ts)：补齐 `73d68af` 遗漏的 3 处 `query.keys` 透传（`streamRawEntries` 软删分页、`count` 软删路径、`runPaginate` 总数统计）；为 `updateRecord()` 增加 `autoSyncKeys?: boolean` 并在 `beforeWrite` 改写值时重同步二级键。
- [batcher.ts](file:///ssd0/git/kvdb-nodejs/src/core/batcher.ts) & [table-batch.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-batch.ts)：复用 `encodedValue` 与 `validatedColumns` 消除 `autoBatch` flush 双重序列化与校验；微批等待期间已过期条目不再回填缓存。
- [adapters/keyv.ts](file:///ssd0/git/kvdb-nodejs/src/adapters/keyv.ts)：修复 Keyv `ttl = 0`（永不过期）被误转为立即过期的问题。
- [schedule/cron-parser.ts](file:///ssd0/git/kvdb-nodejs/src/schedule/cron-parser.ts)：`PREDEFINED_CRON_ALIASES` 改为 `Map` 并支持大小写无关别名，校验非字符串表达式与非有限时间戳。
- [metrics/metrics.ts](file:///ssd0/git/kvdb-nodejs/src/metrics/metrics.ts)：`recordLock()` 不再在 `slowQueryMs === 0` 时误触发慢查询回调。
- [drivers/shared/schema-helpers.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/shared/schema-helpers.ts)：`simpleHash` 改用 `codePointAt(0)` 避免非 BMP 字符截断碰撞。

### Cache 与 TC39 Decorators
- [cache.ts](file:///ssd0/git/kvdb-nodejs/src/cache/cache.ts)：修复 `set()`/`setMany()` 在 `serializeFast()` 抛错时永久泄漏 `activeWrites` 的漏洞；`deleteMany()`/`deleteByPrefix()`/`clear()` 补齐活跃写/全局操作围栏；`bumpKeyVersion()` 阈值放宽至 `50_000` 并刷新顺序；`close()` 幂等清理并拦截关闭后调用。
- [redis-store.ts](file:///ssd0/git/kvdb-nodejs/src/cache/stores/redis-store.ts)、[sqlite-store.ts](file:///ssd0/git/kvdb-nodejs/src/cache/stores/sqlite-store.ts)、[memory-store.ts](file:///ssd0/git/kvdb-nodejs/src/cache/stores/memory-store.ts)：修复并发 `close()` 双关、`setMany([])` 空事务与批语句缓存、以及 `deleteByPrefix()` 无 LRU 扰动遍历。
- [cacheable.ts](file:///ssd0/git/kvdb-nodejs/src/decorators/cacheable.ts) & [cache-key.ts](file:///ssd0/git/kvdb-nodejs/src/decorators/cache-key.ts)：修复 `Symbol.for()` 方法 `WeakMap` 崩溃、私有方法/匿名类键隔离与 `CacheableKey` 分隔符注入碰撞。

### Query Engine
- [projection.ts](file:///ssd0/git/kvdb-nodejs/src/query/projection.ts)：增加 `MAX_ARRAY_INDEX = 10_000` 防稀疏数组 OOM 与负索引属性写入；统一 `MAX_SELECT_PATHS = 64`（兼容内部追加 `_deletedAt`）并校验 `rawProjection`/`rawNonObj`。
- [compiler.ts](file:///ssd0/git/kvdb-nodejs/src/query/compiler.ts)：本地定义并导出 `escapeSqlLike` 消除分层倒置；`$ne`/`$in`/`$nin` 拦截对象/数组操作数并修复混合类型 `$in`/`$nin` + `null` 语义。
- [parser.ts](file:///ssd0/git/kvdb-nodejs/src/query/parser.ts)、[paths.ts](file:///ssd0/git/kvdb-nodejs/src/query/paths.ts)、[evaluator.ts](file:///ssd0/git/kvdb-nodejs/src/query/evaluator.ts)：新增 `MAX_TOTAL_NODES = 2000` 与 `MAX_SORT_FIELDS = 16`；去重路径分段校验；严格纯对象校验；保留 `column` 点分路径收集；`$in`/`$nin` `!exists` 语义与 `compareValues` 规范化 JSON 排序。

### Extensions（PubSub / Queue / Worker / Lock / RateLimiter / Idempotency / Blob）
- [pubsub.ts](file:///ssd0/git/kvdb-nodejs/src/pubsub/pubsub.ts)：原生订阅改用 `deserialize()`；跨实例轮询改用 2s 滑动回看窗口 + 有界去重 `seenIds` 防止时钟偏移丢消息；收紧 `nativeSubscribe` 异常传播。
- [queue.ts](file:///ssd0/git/kvdb-nodejs/src/queue/queue.ts) & [worker.ts](file:///ssd0/git/kvdb-nodejs/src/queue/worker.ts)：防碰撞编码 `scheduleKey`、复用 `getScheduleTable()`、原子化 `pushMany()`/`ack(removeOnComplete)`/`retryFailed(jobId)`、流式极简投影 `unschedule()`、`scheduleToken` 防复活、`clean()` 防死循环、参数边界校验；`Worker` 防 `NaN` 定时器、心跳防重叠与 `"leaseLost"` 事件、仅在活跃转空闲时触发 `"drained"`。
- [lock.ts](file:///ssd0/git/kvdb-nodejs/src/lock/lock.ts)、[rate-limiter.ts](file:///ssd0/git/kvdb-nodejs/src/limiter/rate-limiter.ts)、[idempotent.ts](file:///ssd0/git/kvdb-nodejs/src/idempotency/idempotent.ts)、[blob.ts](file:///ssd0/git/kvdb-nodejs/src/blob/blob.ts)：锁释放优先事务删除与真实 `acquiredAt`、支持短 TTL 心跳；限流精确浮点滑动窗口与冲突重试；幂等 `customTables` LRU 上限 100、慢任务心跳与错误文本截断；Blob 全接口键校验、防悬空 meta 与并发删除竞态、共享过期语义。

### 五大驱动与 Multi-Key 一致性
- **SQLite** ([dialect.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/sqlite/dialect.ts), [sqlite-utils.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/sqlite/sqlite-utils.ts), [sqlite-driver.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/sqlite/sqlite-driver.ts), [sqlite-schema-table.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/sqlite/sqlite-schema-table.ts))：补齐 `sortTarget`；事务隔离全覆盖（生成器 `waitForTxIsolation` 防死锁）；`close()` 等待 `txChain`；原子化 `openSchemaTable`/`addKey`/`addIndex`；全量 `closeStatement` 与批语句缓存；`safeIndexName`；`ttlMs <= 0` 立即删除；`mapSchemaRow` 缺失列对齐与 `countByColumn` boolean 规范化。
- **PostgreSQL** ([dialect.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/postgres/dialect.ts), [postgres-driver.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/postgres/postgres-driver.ts), [postgres-schema-table.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/postgres/postgres-schema-table.ts))：修复 `sortTarget` JSONB 标量绑定、`pathArray` `"NULL"` 引用、`pathLiterals` 整数检查、`parseColumns` JSONB 字符串二次解析与 `BIGINT` 精度保护；嵌套 Savepoint 补 `RELEASE SAVEPOINT` 并去重；`addIndex` 事务隔离；动态 `CHUNK_SIZE` 与 `ANY($1)` 分块；`countByColumn` JSON `stableStringify`；`ttlMs <= 0` 立即删除；`purgeExpired` 仅忽略 `42P01`。
- **MySQL** ([dialect.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mysql/dialect.ts), [mysql-driver.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mysql/mysql-driver.ts), [mysql-schema-table.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mysql/mysql-schema-table.ts))：修复 `setMany` 先删后写复活、`openSchemaTable` 单连接池死锁与锁名哈希截断、先建索引再注册；Savepoint 补 `RELEASE SAVEPOINT` 并去重；复用 `MYSQL_CAPABILITIES`；`addIndex` 事务隔离；`setRecord`/`setRecords` `ttlMs <= 0` 删除与动态分块；`countByColumn` boolean/JSON 规范化；`addKey` JSON 默认值回填与幂等重试；`MysqlDialect.isString` 列类型检查。
- **MongoDB & Redis** ([compiler.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mongodb/compiler.ts), [mongodb-driver.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mongodb/mongodb-driver.ts), [mongo-schema-table.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mongodb/mongo-schema-table.ts), [redis-driver.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/redis/redis-driver.ts))：MongoDB `$like` PCRE ReDoS 防护、`_v` CAS 防 ABA、先建索引再注册、`safeIndexName`、`timestamps: false` 完整支持、`addKey`/`addIndex` 事务 session 透传、`countByColumn` JSON 规范化、`ttlMs <= 0` 删除、复用 `findCursor` 与 `escapeMongoRegex`；Redis `readKeysWithTtl` `-2` 过期修正、`SCAN` 去重、`nativeRateLimitConsume` 参数校验与移除 `math.floor`、复用 `REDIS_CAPABILITIES`。

### 测试与回归
- 新增 [audit-regression-multikey-consistency.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/audit-regression-multikey-consistency.test.ts)。
- 稳定 [query-pushdown-explain.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/query-pushdown-explain.test.ts) 的 `yieldEvery` 事件循环让渡断言。
- 同步更新 [maintenance.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/maintenance.test.ts)、[postgres-e2e.test.ts](file:///ssd0/git/kvdb-nodejs/test/e2e/postgres-e2e.test.ts) 与 [postgres-multikey.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/postgres-multikey.test.ts) 以匹配修正后的 `ttlMs <= 0` 立即删除与真实 `JSONB` 对象返回契约。

---

## 3. 历史里程碑归档索引

- **Milestone 1 (`TASK-001` ~ `TASK-014`)**: 核心 KV 存储、统一查询 AST、SQLite/PG/Mongo 驱动、独立 Cache 与 TC39 装饰器。
- **Milestone 2 (`TASK-015` ~ `TASK-022`)**: 动态 Multi-Key 物理索引架构、演进与合规套件。
- **Milestone 3 (`TASK-023` ~ `TASK-041`)**: Query Cache、Redis/MySQL 驱动、Queue/Worker/Cron、AutoBatch、Lock/RateLimiter/Idempotency/Keyv、软删除/PubSub/Blob/Metrics、文档标准化、迁移原生 `node:sqlite` 与流式游标基准。
- **Milestone 4 (`TASK-042` ~ `TASK-046`)**: P0 安全并发加固、代码去重、核心语义对齐、最新 DB 适配与 Docker 验证。
- **Milestone 5 & 6 (`TASK-047` ~ `TASK-054`)**: 显式事务、`select` 投影下推、`explain()`、排序 Keyset 游标、自适应批处理、`$all`/`$size`、Redis Lua 1-RTT 与 5 引擎 CI。
- **Milestone 7 & 8 (`TASK-055` ~ `TASK-063`)**: 数值 JSON 排序修复、Redis 原生 Pub/Sub、批处理热路径、模块化拆分、子路径导出与全面审计修复。
- **Milestone 9 & 10 (`TASK-064` ~ `TASK-070`)**: `KVDB.open`、`Symbol.asyncDispose`、`defineSchema`、高频 DX 原语与 Multi-Key `KeyDefinition.path` 自动同步 / `insert()`。
- **Milestone 11 (`TASK-071` ~ `TASK-072`)**: `table-cache.ts` / `table-dx.ts` 模块化、统一 `keys` 语义与严格 URL scheme 校验（`73d68af`），以及本次全面审计修复与 5 引擎实库回归。

详细任务清单见 [TASK_INDEX.md](file:///ssd0/git/kvdb-nodejs/docs/AI/TASK_INDEX.md)，历史决策见 [DECISIONS.md](file:///ssd0/git/kvdb-nodejs/docs/AI/DECISIONS.md)。

---

## 4. v1.0.0 架构瘦身、统一契约与文档清理（`TASK-072` ~ `TASK-073`）

- **模块认知拆分**（零运行时循环依赖；注：v2.0.0 加固后共有 4 个文件略超 800 行：`mongo-schema-table.ts` 859L、`redis-driver.ts` 856L、`table.ts` 816L、`mysql-schema-table.ts` 808L）：
  - `src/core/table.ts`：`2,323 → 735` 行，拆出 `table-read.ts`（742L）、`table-write.ts`（699L）、`table-delete.ts`（377L）。
  - `src/queue/queue.ts`：`1,000 → 548` 行，拆出 `queue-schedule.ts`（229L）、`queue-admin.ts`（164L）。
  - `src/core/kvdb.ts`：`840 → 719` 行，拆出 `kvdb-factory.ts`（129L）。
  - 共享驱动基盘：`src/drivers/shared/sql-cursor.ts`（收口 PG/MySQL 4 份 `findCursor`）、`sql-driver-utils.ts`（统一 5 处异步 Savepoint 与 3 处 SQL `purgeExpired`）、`schema-helpers.ts`（`normalizeGroupCountKey`、`applyMissingColumnDefault`）。
- **v1.0.0 破坏性清理与语义对齐**：
  - `package.json` 升至 `1.0.0`；公开 API 彻底移除 `columns` 别名，全仓统一为唯一规范 `keys`（`src/core/`、`src/queue/`、`src/query/parser.ts`、`examples/`、`test/` 与文档全同步）。
  - 修复 MySQL `renderJsonScalar()` 显式 JSON `null` 被转为字符串 `'null'` 的问题。
  - `src/` 中 `any` 从 **116 处降至 6 处**（`-94.8%`）；`"__KVDB_*"` 字符串哨兵清零（`12 → 0`）；`softDelete` `count()` AST 下推；`autoIndex` 接入 `streamRawEntries`；`Blob.getBlob()` 单缓冲原地解码；`Cache` 3+ 层回退修正。
- **文档全面清理**：修正 `docs/SPEC.md`（消除 `set({...})` 虚假重载、`columns` 别名、`getBy` 返回值、`dir`/`source`、`pending`/`dedupKey`/`queue.process`/`worker.stop`/`clean({state})`、错误 `DatabaseMetrics` 结构与 `getBlobStream` 返回值漂移）、`docs/AI/GOAL.md`（移除过时的 `better-sqlite3` 与“待验证/后续规划 Redis、MySQL”表述）、`docs/ARCHITECTURE.md`、`README.md`（修正 `56` 文件 / `609` 用例与队列 `priority` 示例）、`examples/README.md`（补齐 `22` ~ `27`）与 `AGENTS.md`。

### 验证命令指南
```bash
pnpm lint
pnpm test
pnpm build
pnpm examples
# 需启动 docker-compose.test.yml
pnpm test:compliance:all
```

---

## 5. 全面质量与 AI 友好性升级收尾

- **开源与发布基础件**：新增 [LICENSE](file:///ssd0/git/kvdb-nodejs/LICENSE)（MIT）、[CHANGELOG.md](file:///ssd0/git/kvdb-nodejs/CHANGELOG.md)（v1.0.0 破坏性变更与 `columns` → `keys` 迁移指南）与 [CONTRIBUTING.md](file:///ssd0/git/kvdb-nodejs/CONTRIBUTING.md)，并在 [README.md](file:///ssd0/git/kvdb-nodejs/README.md) 增加链接。
- **CI 矩阵**：[.github/workflows/ci.yml](file:///ssd0/git/kvdb-nodejs/.github/workflows/ci.yml) 新增 `compat` 矩阵 job（Node `22` / `24` 运行 `lint` / `build` / `test`），保留 `verify` job 执行 5 引擎实库合规。
- **规则与任务目录收敛**：
  - 统一 [AGENTS.md](file:///ssd0/git/kvdb-nodejs/AGENTS.md) 与 `docs/AI_AGENT_PROMPT.md` 的 Git 提交规则（不默认自动 commit/push，移除硬编码模型署名），并将 Node 版本基线对齐 `package.json`（`>=22.13.0`）。
  - 去除 [SKILL.md](file:///ssd0/git/kvdb-nodejs/docs/AI/SKILL.md) 中硬编码的本机路径与个人账号，保持开源可移植。
  - 修复 `TASK-042` ~ `TASK-046` 陈旧 `TODO` 状态并将全部 27 个已完成任务文件归档至 `docs/AI/tasks/completed/`（活跃目录清零）。
  - 修正 `src/queue/*.ts` 与 `src/core/batcher.ts` 的任务文档引用路径。
- **代码与类型细节收口**：
  - [batcher.ts](file:///ssd0/git/kvdb-nodejs/src/core/batcher.ts)：`PendingBatchItem.resolves` 从 `any` 收紧为 `boolean`。
  - [sqlite-driver.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/sqlite/sqlite-driver.ts) 与 [sqlite-schema-table.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/sqlite/sqlite-schema-table.ts)：`statements` 改为可选并通过 `requireStatements()` 抛出显式 `KvdbConnectionError`，消除关闭/销毁处的 `as unknown as`；并将建表/建索引 DDL（`createSqliteSchemaTableDdl`）下沉至 `sqlite-schema-table.ts`，`sqlite-driver.ts` 降至 746 行（后续 v2.0.0 加固后为 760 行）。
  - [cache.ts](file:///ssd0/git/kvdb-nodejs/src/cache/cache.ts)：修复错位注释。
  - 为 `metrics.ts`、`sqlite-store.ts`、`cache.ts`、`pubsub.ts` 的 4 处空 `catch {}` 补充原因注释。
- **测试命名领域化**：将 17 个 `test/unit/taskNNN-*.test.ts` 重命名为按功能域组织的清晰文件名，同步更新 [TASK_INDEX.md](file:///ssd0/git/kvdb-nodejs/docs/AI/TASK_INDEX.md) 与本文件。

---

## 6. 文档定位与元数据对齐（2026-12-19）

- **定位修正**：明确 `kvdb-sdk` 核心目标是 **AI 友好、易用、零外部基础设施起步、生产可用且可靠**，不替代 Drizzle/Prisma/Kysely（强关系/JOIN）、BullMQ/Temporal（大规模分布式队列）或专业 Redis 集群。已同步至 [README.md](file:///ssd0/git/kvdb-nodejs/README.md)、[AGENTS.md](file:///ssd0/git/kvdb-nodejs/AGENTS.md)、[GOAL.md](file:///ssd0/git/kvdb-nodejs/docs/AI/GOAL.md)、[SPEC.md](file:///ssd0/git/kvdb-nodejs/docs/SPEC.md)、[ARCHITECTURE.md](file:///ssd0/git/kvdb-nodejs/docs/ARCHITECTURE.md) 与 [SKILL.md](file:///ssd0/git/kvdb-nodejs/docs/AI/SKILL.md)。
- **元数据与示例修正**：
  - [package.json](file:///ssd0/git/kvdb-nodejs/package.json)：补齐 `author`、`homepage`、`repository`、`bugs` 字段，并将 `docs/AI/SKILL.md` 纳入 `files` 发布清单。
  - [README.md](file:///ssd0/git/kvdb-nodejs/README.md)：`RateLimiter` 示例改用 `result.retryAfterMs`（与 `RateLimitResult` 语义一致），修正测试文件数/用例数描述。
  - [SPEC.md](file:///ssd0/git/kvdb-nodejs/docs/SPEC.md)：更新 `v2.0.0` 当前版本说明与 `RateLimitResult` 示例（补齐 `retryAfterMs: 0`）。
  - [AGENTS.md](file:///ssd0/git/kvdb-nodejs/AGENTS.md)：同步当前状态为 `v2.0.0` 与 5 驱动现状。
  - 本文件：修正过期测试统计与文件行数描述。

---

## 7. 深度代码审计修复与去历史包袱（2026-12-19）

- **并发与事务原子性**：[table-write.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-write.ts) 在存在 `beforeWrite` hook 时，对 `update()` / `updateRecord()` 在驱动支持 `transaction()` 且未处于外层事务时自动包裹事务执行，消除非原子 `get → set` 丢写隐患；修正 `parsedCurrent?.expiresAt !== undefined` 判定。
- **定时调度与 Worker 生命周期**：
  - [queue-schedule.ts](file:///ssd0/git/kvdb-nodejs/src/queue/queue-schedule.ts)：jobId 纳入 `scheduleToken` 并在覆盖同名调度时先收集再取消旧 `delayed`/`waiting` 任务，彻底阻断旧任务复活与 SQLite 游标边遍历边删除风险。
  - [worker.ts](file:///ssd0/git/kvdb-nodejs/src/queue/worker.ts)：未 `start()` 的 `Worker` 调用 `close()` 也触发 `"closed"` 事件，防止 `KVDB.activeWorkers` 泄漏；禁止在 `close()` 后重启（抛 `KvdbQueueError`）。
- **批处理缓存与契约去历史包袱**：
  - [table-batch.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-batch.ts)：顺序模式（`coalesce: false`）在 `skipCache: true` 时同步删除旧缓存，与合并模式一致。
  - [kvdb.ts](file:///ssd0/git/kvdb-nodejs/src/core/kvdb.ts) & 四大驱动 `dropSchemaTable()`：统一返回真实 `boolean`（不再恒返 `true`）；`alterTable()` 表不存在时直接抛 `KvdbSchemaError`，不再污染 `tableCache`。
  - 彻底将公开 API `countByColumn` 重命名为 `countByKey`（无旧别名），同步更新 4 驱动、`table-read.ts`、`table.ts`、`queue-admin.ts`、测试与 `docs/AI/SKILL.md`。
  - [serializer.ts](file:///ssd0/git/kvdb-nodejs/src/core/serializer.ts)：抽取 `isDisallowedBuiltin()`，在顶层与嵌套属性路径均拒绝 `Buffer`（与 `Uint8Array` 对齐）；统一循环引用报错路径格式。
  - [table-dx.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-dx.ts)：`increment()` 遇数组非数字路径显式抛 `KvdbQueryError`，防止挂 expando 属性静默丢数据。
  - [compiler.ts](file:///ssd0/git/kvdb-nodejs/src/query/compiler.ts)：清理过时 `"in v1"` 错误文案。
- **AI 友好性提升**：`package.json` `files` 加入 `docs/AI/SKILL.md`；补齐 [errors.ts](file:///ssd0/git/kvdb-nodejs/src/core/errors.ts) 与 [table-schema.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-schema.ts) 导出 JSDoc，并修正 `defineSchema` 注释中残留的 `Columns` 为 `Keys`。
- **回归测试与验证**：新增 [audit-fixes-v21.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/audit-fixes-v21.test.ts)；`pnpm lint` 0 错误；`pnpm test` **55 passed / 6 skipped（61 文件）、485 passed / 54 skipped（539 用例）**；`pnpm build` 通过；`pnpm examples` 27/27 执行通过（Redis/MySQL 示例因无本地服务按设计跳过）。
