# SESSION_STATE.md — 当前工程会话状态与跨 Session 交接

> 本文件是跨 AI 会话恢复的直接事实来源。
> 每次会话开始时**必须首先读取本文件**，每次会话结束前**必须更新本文件**。

---

## 1. 核心状态概要

- **当前 Goal**: Milestone 10 — Multi-Key 搜索键零样板自动同步（`KeyDefinition.path`、O(1) 写入与更新全链路自动提取同步、`table.insert()`）
- **当前 Task**: `TASK-068` ~ `TASK-070` 全部完成（历史任务 `TASK-001` ~ `TASK-070` 全部收口）
- **当前状态**: **DONE**（`pnpm lint` 0 错误；`pnpm build` 通过；`pnpm examples` **27/27 全量通过**；Docker 5 引擎环境下 `pnpm test` `52 passed | 1 skipped (53)` / **548 passed | 43 skipped (591)** 全量通过，仅 `postgres-e2e.test.ts` 因未设独立 `TEST_POSTGRES_URL` 跳过；临时容器已清理）

---

## 2. 本次阶段交付清单 (Milestone 10: `TASK-068` ~ `TASK-070`)

1. **Multi-Key 搜索键 O(1) 自动提取与同步 (`TASK-068` & `TASK-069`)**:
   - [table-schema.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-schema.ts)：`KeyDefinition` 新增可选 `path?: string`；通过 `WeakMap` 缓存预编译路径段实现 `resolveSchemaKeysForSet()` 与 `resolveSchemaKeysForUpdate()` 零重复拆分读取。显式传入 `options.keys` 永远优先，普通无 schema KV 表零开销，更新时未包含的独立物理列保持原值不误擦除。
   - [table.ts](file:///ssd0/git/kvdb-nodejs/src/core/table.ts)、[table-batch.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-batch.ts)、[batcher.ts](file:///ssd0/git/kvdb-nodejs/src/core/batcher.ts) 与 [table-mutations.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-mutations.ts)：将自动同步全链路接入 `set` / `setMany` / `setIfAbsent` / `patch` / `update`（含 `autoBatch` pending 合并）/ `updateRecord` / `updateMany` / `updateWhere`（支持 `{ autoSyncKeys: false }` 按需关闭）；新增无主键防重写入 `insert(value, options?)`（自动抽取主键或生成 UUID 并返回 `{ key, value, columns }`）。
   - 同时修复 PG/MySQL 空键并发 `FOR UPDATE + INSERT` 覆盖与 InnoDB 死锁（`1062` / `1213`），优化 `deleteWhere` 极简投影与 `keys()` 零 `JSON.parse` 遍历。
2. **测试与示例验证 (`TASK-070`)**:
   - 新增 [task068-070-multikey-autosync.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task068-070-multikey-autosync.test.ts)（3 项），并同步更新 [27-production-dx-ergonomics.ts](file:///ssd0/git/kvdb-nodejs/examples/27-production-dx-ergonomics.ts)、[SPEC.md](file:///ssd0/git/kvdb-nodejs/docs/SPEC.md) §29、[DECISIONS.md](file:///ssd0/git/kvdb-nodejs/docs/AI/DECISIONS.md)（`KD-29`）与 [TASK_INDEX.md](file:///ssd0/git/kvdb-nodejs/docs/AI/TASK_INDEX.md)。

---

## 3. 前次阶段交付归档 (Milestone 9: `TASK-064` ~ `TASK-067`)

1. **零配置连接、现代资源生命周期与可观测性 (`TASK-064`)**:
   - [kvdb.ts](file:///ssd0/git/kvdb-nodejs/src/core/kvdb.ts)：新增 `KVDB.open(urlOrOptions, overrides?)` 与 `detectDriverFromUrl()`（URL scheme 自动识别）、统一连接池捷径 `poolConfig`（保留 `pool` 透传优先级）、`[Symbol.asyncDispose]()` 支持 `await using`，以及 `capabilities()` / `stats()` 运行时自省快照；同步为 [LockHandle](file:///ssd0/git/kvdb-nodejs/src/lock/types.ts) 与 [Subscription](file:///ssd0/git/kvdb-nodejs/src/pubsub/types.ts) 实现 `[Symbol.asyncDispose]()`。
   - [errors.ts](file:///ssd0/git/kvdb-nodejs/src/core/errors.ts)：保留 5 个原有 `KvdbErrorCode` 不变，新增细粒度 `detailCode`、`KvdbNotFoundError` / `KvdbConflictError` / `KvdbTimeoutError` 与类型守卫 `isKvdbError(err, codeOrDetail?)`。
   - [metrics.ts](file:///ssd0/git/kvdb-nodejs/src/metrics/metrics.ts) 与 [types.ts](file:///ssd0/git/kvdb-nodejs/src/metrics/types.ts)：新增 `slowQueryMs` / `onSlowQuery` 脱敏慢操作回调，由 `Table` 透传精确 `namespace` 与 `operation`。
2. **单一事实来源 Schema 与高频 Table DX 原语 (`TASK-065` & `TASK-066`)**:
   - [table-schema.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-schema.ts) 与 [kvdb.ts](file:///ssd0/git/kvdb-nodejs/src/core/kvdb.ts)：新增 `defineSchema()` 与 `InferSchemaColumns<S>`，配合 `db.schemaTable(namespace, schema, options?)` 自动完成列类型推导。
   - [table.ts](file:///ssd0/git/kvdb-nodejs/src/core/table.ts) 与 [table-query.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-query.ts)：新增 `findOne`、`findOneRecord`、`getOrThrow`、`getOrSet`（内置进程内 Singleflight 防并发击穿）、`setIfAbsent`、`patch`、`updateMany`、`updateWhere`、`deleteWhere`、`paginate`、`scan`、`keys`（跨 KV 与 SchemaTable 统一支持）以及 `Table.get(..., { skipCache })`；为 `explain()` 新增可行动 `hints` 建议；补全 [index.ts](file:///ssd0/git/kvdb-nodejs/src/index.ts) 与 [SPEC.md](file:///ssd0/git/kvdb-nodejs/docs/SPEC.md) §28 文档。
3. **回归与示例验证 (`TASK-067`)**:
   - 新增 [task064-067-production-dx.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task064-067-production-dx.test.ts)（5 项集成场景测试）与 [27-production-dx-ergonomics.ts](file:///ssd0/git/kvdb-nodejs/examples/27-production-dx-ergonomics.ts)。

---

## 3. 前次阶段交付归档 (Milestone 8: `TASK-059` ~ `TASK-063`)

1. **查询引擎、投影、求值器与序列化/软删除修复 (`TASK-059`)**:
   - [parser.ts](file:///ssd0/git/kvdb-nodejs/src/query/parser.ts)：限制嵌套 `$` 前缀操作符注入、增加 1000 节点查询宽度上限、`assertSafeJsonOperand` 拒绝非 JSON 值（`RegExp`/`Function`/`NaN`/`Infinity`/循环引用/原型键）、恢复非 plain object `"columns"`/`"value"` 键直查语义并将 `select` 放宽至 64 字段。
   - [evaluator.ts](file:///ssd0/git/kvdb-nodejs/src/query/evaluator.ts)、[compiler.ts](file:///ssd0/git/kvdb-nodejs/src/query/compiler.ts)、[projection.ts](file:///ssd0/git/kvdb-nodejs/src/query/projection.ts)、[paths.ts](file:///ssd0/git/kvdb-nodejs/src/query/paths.ts) 与 [mongodb/compiler.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mongodb/compiler.ts)：使用线性时间 `$like` 匹配彻底消除 ReDoS、为 `isEqual` 加入循环引用防护、统一 `$eq/$ne/$in/$nin` 对 `undefined`/`null` 语义及 PostgreSQL 异构 `$in` 类型分组、修复 `compareValues` 跨类型传递性与 Schwartzian 排序、`projectValue` 深拷贝及 64 user fields + `_deletedAt` 兼容；[soft-delete.ts](file:///ssd0/git/kvdb-nodejs/src/core/soft-delete.ts)、[expiry.ts](file:///ssd0/git/kvdb-nodejs/src/core/expiry.ts) 与 [serializer.ts](file:///ssd0/git/kvdb-nodejs/src/core/serializer.ts) 修复数组/空值软删误判、保留已存在 `_deletedAt` 文档还原、TTL 安全整数边界与装箱原始类型处理。
2. **Core、WriteBatcher、Table、Cache 与 Decorators 并发一致性修复 (`TASK-060`)**:
   - [batcher.ts](file:///ssd0/git/kvdb-nodejs/src/core/batcher.ts)、[table-batch.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-batch.ts) 与 [table.ts](file:///ssd0/git/kvdb-nodejs/src/core/table.ts)：透传 `skipCache` 防止敏感写通过 `autoBatch` 污染缓存；修复 `WriteBatcher.clear()` 后的 `completedSeq` 回退、`delete -> set` 提前 resolve 与 `ttlMs` 隐式继承；为 `get`/`getMany` 缓存回填增加 `keyMutationVersions` 并发写围栏；对齐 `executeDirectUpdate`/`updateRecord`/`getRecord`/`getBy` 生命周期钩子与 `activeUpdates` 同步；修复 `deleteMany` 去重及仅生效一次副作用；收敛 `increment()` 数值校检与数组越界；[kvdb.ts](file:///ssd0/git/kvdb-nodejs/src/core/kvdb.ts) 与 [auto-index.ts](file:///ssd0/git/kvdb-nodejs/src/core/auto-index.ts) 收紧关闭屏障、drop 原子顺序、内部表保护、凭据脱敏与 LRU 刷新。
   - [cache.ts](file:///ssd0/git/kvdb-nodejs/src/cache/cache.ts)、[sqlite-store.ts](file:///ssd0/git/kvdb-nodejs/src/cache/stores/sqlite-store.ts)、[redis-store.ts](file:///ssd0/git/kvdb-nodejs/src/cache/stores/redis-store.ts)、[cacheable.ts](file:///ssd0/git/kvdb-nodejs/src/decorators/cacheable.ts) 与 [cache-key.ts](file:///ssd0/git/kvdb-nodejs/src/decorators/cache-key.ts)：新增活跃写围栏与 `setMany` 去重后写胜出顺序、SQLite Cache 分块批读写及关闭检查、Redis store 关闭竞赛防护、TC39 `@Cacheable` 静态/实例缓存键隔离。
3. **五大驱动与物理 SchemaTable 事务/批处理/编码修复 (`TASK-061`)**:
   - SQLite ([sqlite-driver.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/sqlite/sqlite-driver.ts)、[sqlite-schema-table.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/sqlite/sqlite-schema-table.ts)、[sqlite/dialect.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/sqlite/dialect.ts))：增加 `withTxIsolation` 与嵌套保存点串行化、分块 500 键避免变量上限溢出、防止 `getRecords` 冲刷语句缓存、补齐 `getRecordByKey` 过期过滤与 `dropSchemaTable` 资源释放、移除路径双转义。
   - PostgreSQL ([postgres-driver.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/postgres/postgres-driver.ts)、[postgres-schema-table.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/postgres/postgres-schema-table.ts)、[postgres/dialect.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/postgres/dialect.ts)) 与 MySQL ([mysql-driver.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mysql/mysql-driver.ts)、[mysql-schema-table.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mysql/mysql-schema-table.ts)、[mysql/dialect.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mysql/dialect.ts))：索引名长度安全化、`setMany`/`setRecords` 键去重防 `21000`、全方法路由当前 `queryable` 事务连接与串行 Savepoint、`GET_LOCK` 超时明确抛 `KvdbConnectionError`、惰性删除带 `expires_at <= now` 守卫、修正 MySQL `LONGTEXT` 默认值与 `jsonPath` 反斜杠转义。
   - MongoDB ([mongodb-driver.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mongodb/mongodb-driver.ts)、[mongo-schema-table.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mongodb/mongo-schema-table.ts)) 与 Redis ([redis-driver.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/redis/redis-driver.ts))：连接失败关闭客户端、`_v` CAS 与事务内禁盲目重试、`limit: 0` 返回空、`createdAt` 用户列不与 `$setOnInsert` 冲突、`openSchemaTable` 并发 Schema 一致性复检；Redis 校准 `supportsTransactions: false`、CAS 脚本消除哨兵字符串碰撞、独立订阅读写关闭竞态防护与 `findCursor` `limit: 0` 守卫。
4. **Queue/Worker/Blob/Lock/Limiter/Idempotency/PubSub 修复与回归验收 (`TASK-062` & `TASK-063`)**:
   - [queue.ts](file:///ssd0/git/kvdb-nodejs/src/queue/queue.ts) 与 [worker.ts](file:///ssd0/git/kvdb-nodejs/src/queue/worker.ts)：移除 `ack()`/`nack()` 重复触发并在 `_kvdb_schedules` 增加 `lastTriggeredJobId` 去重、补齐 `pushMany()` `jobId` 去重与 `unschedule()` 待执行定时任务清理、增加 `releaseLease()` 防关闭停机消耗重试次数、分离处理器失败与 `ack()` 错误。
   - [blob.ts](file:///ssd0/git/kvdb-nodejs/src/blob/blob.ts)、[lock.ts](file:///ssd0/git/kvdb-nodejs/src/lock/lock.ts)、[rate-limiter.ts](file:///ssd0/git/kvdb-nodejs/src/limiter/rate-limiter.ts)、[idempotent.ts](file:///ssd0/git/kvdb-nodejs/src/idempotency/idempotent.ts) 与 [pubsub.ts](file:///ssd0/git/kvdb-nodejs/src/pubsub/pubsub.ts)：消除 `putBlobStream`/`getBlobStream` 未捕获 Promise 拒绝与空分块损坏风险、删除顺序改为先删分块再删元数据；修复 `LockManager` 瞬态续约误杀/释放竞态与短 TTL 心跳；`RateLimiter` 窗口隔离与类型化错误；`IdempotencyManager` 支持 `options.tableName` 并隔离落库异常与业务拒绝状态；`PubSubManager` 同回调多订阅独立退订与关闭竞赛清理。
   - 新增回归测试 [task059-063-audit-fixes.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task059-063-audit-fixes.test.ts)（13 项测试），并更新 [DECISIONS.md](file:///ssd0/git/kvdb-nodejs/docs/AI/DECISIONS.md)（`KD-27`）与 [TASK_INDEX.md](file:///ssd0/git/kvdb-nodejs/docs/AI/TASK_INDEX.md)。

---

## 3. 前次阶段交付归档 (Milestone 7: `TASK-055` ~ `TASK-058`)

1. **数值 JSON 排序/Keyset 修复、原子软删除与 `explain` 校准 (`TASK-055`)**:
   - `SortSpec` 与 `FindQuery.sort` 新增可选 `type?: "string" | "number" | "boolean"`；[compiler.ts](file:///ssd0/git/kvdb-nodejs/src/query/compiler.ts) 引入 `SqlDialect.sortTarget`，[postgres/dialect.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/postgres/dialect.ts) 与 [mysql/dialect.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mysql/dialect.ts) 对未显式指定类型的 JSON 排序改用类型感知表达式（`NULLIF(..., 'null'::jsonb)` / `NULLIF(JSON_EXTRACT(...), CAST('null' AS JSON))`）与类型化参数绑定（[schema-helpers.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/shared/schema-helpers.ts)），彻底修复 `"10" < "2"` 字典序错乱。
   - `softDelete` 模式下 `delete()` 与 `restore()` 接入 `runWithActiveUpdateLock` 与原子 `update`/`updateRecord`；`count()` 下推 `select: ["_deletedAt"]` 避免全字段传输；[table-query.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-query.ts) 校准 `explain()` 的 SQLite Schema 物理表名并补齐完整 `WHERE (expires_at AND predicate [AND key LIKE])` + `ORDER BY` + `LIMIT/OFFSET` 预览；[queue.ts](file:///ssd0/git/kvdb-nodejs/src/queue/queue.ts) 消除 `QUEUE_TABLE_SCHEMA` 重复字面量并将 `retryFailed()` 升级为批量 `setMany()`。
2. **Redis 原生 Pub/Sub、Cache 分层批处理与 SchemaTable/SoftDelete 批量热路径 (`TASK-056`)**:
   - [types.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/types.ts) 新增可选 `nativePublish`/`nativeSubscribe` 与 `SchemaTableDriver.getRecords`。
   - [redis-driver.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/redis/redis-driver.ts) 通过懒创建独立 `duplicate()` 订阅连接实现原生 `PUBLISH`/`SUBSCRIBE` 并将 `readKeysWithTtl()` 合并为单条 Pipeline（RTT 减半），[pubsub.ts](file:///ssd0/git/kvdb-nodejs/src/pubsub/pubsub.ts) 自动优先走原生快路径，并对 SQL/Mongo 轮询路径加入温和空载退避（1.5x 步进，上限 `max(pollIntervalMs * 4, 250)`，`publish` 或收到消息立即复位）。
   - [cache.ts](file:///ssd0/git/kvdb-nodejs/src/cache/cache.ts) 暴露分层批量 `getMany`/`setMany`/`deleteMany` 并接入 `Table.getMany()` / `emitWriteEffects` / `deleteMany` / [table-batch.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-batch.ts)；[rate-limiter.ts](file:///ssd0/git/kvdb-nodejs/src/limiter/rate-limiter.ts) 的 `check()`/`reset()` 改走批量接口；[serializer.ts](file:///ssd0/git/kvdb-nodejs/src/core/serializer.ts) 为 `deserialize()` 增加安全 V8 原生快路径；四引擎 `*SchemaTable` 全面实现 `getRecords(keys)`，消除缓存与数据库端 N+1。
3. **Plugin Hooks 全路径对齐与认知模块化拆分 (`TASK-057`)**:
   - `beforeWrite`/`afterWrite` 对齐 `setMany()`；`beforeRead`/`afterRead` 对齐 `getMany()`/`find()`/`findCursor()`/`findRecords()`/`findRecordsCursor()`/`getRecord()`/`getBy()`（并通过内部 `streamRawCursor` 避免 `QueryCache` 重复解密）；`beforeQuery`/`afterQuery` 对齐 SchemaTable。
   - 拆出 [table-batch.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-batch.ts)、[table-query.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-query.ts)、[table-mutations.ts](file:///ssd0/git/kvdb-nodejs/src/core/table-mutations.ts) 并通过内部 `runCachedQuery` 等复用精简 [table.ts](file:///ssd0/git/kvdb-nodejs/src/core/table.ts)；复用 `assertPrimitiveKey` 消除 Mongo 驱动重复实现；拆出四引擎独立 SchemaTable 模块（[sqlite-schema-table.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/sqlite/sqlite-schema-table.ts)、[postgres-schema-table.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/postgres/postgres-schema-table.ts)、[mysql-schema-table.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mysql/mysql-schema-table.ts)、[mongo-schema-table.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/mongodb/mongo-schema-table.ts)）。
4. **子路径导出、工具链修复、文档/示例同步与实库验证 (`TASK-058`)**:
   - [tsup.config.ts](file:///ssd0/git/kvdb-nodejs/tsup.config.ts) 与 [package.json](file:///ssd0/git/kvdb-nodejs/package.json) 新增 9 个子路径导出（`kvdb-sdk/cache`、`kvdb-sdk/sqlite`、`kvdb-sdk/postgres`、`kvdb-sdk/mysql`、`kvdb-sdk/mongodb`、`kvdb-sdk/redis`、`kvdb-sdk/queue`、`kvdb-sdk/decorators`），收紧 `engines.node` 至 `>=22.13.0`，修复 `lint` / `typecheck:strict` 脚本。
   - 修复 [README.md](file:///ssd0/git/kvdb-nodejs/README.md)、[BUILD.md](file:///ssd0/git/kvdb-nodejs/docs/BUILD.md) 多处 API 示例漂移与 [21-practical-plugins-encryption-metrics.ts](file:///ssd0/git/kvdb-nodejs/examples/21-practical-plugins-encryption-metrics.ts) 的 `better-sqlite3` 类型残留；更新 [SPEC.md](file:///ssd0/git/kvdb-nodejs/docs/SPEC.md)、[ARCHITECTURE.md](file:///ssd0/git/kvdb-nodejs/docs/ARCHITECTURE.md)、[DECISIONS.md](file:///ssd0/git/kvdb-nodejs/docs/AI/DECISIONS.md)（`KD-26`）与 [TASK_INDEX.md](file:///ssd0/git/kvdb-nodejs/docs/AI/TASK_INDEX.md)。
   - 新增 [task055-058-upgrades.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task055-058-upgrades.test.ts)（6 项），增强 [driver-compliance.ts](file:///ssd0/git/kvdb-nodejs/test/compliance/driver-compliance.ts) 与 [redis-driver.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/redis-driver.test.ts)（真实 Redis 跨实例 PubSub）。

---

## 3. 前次阶段交付归档 (Milestone 6: `TASK-051` ~ `TASK-054`)

1. **查询 `select` 驱动下推、SQLite 事件循环让渡与 `table.explain()` (`TASK-051`)**:
   - 新增 [projection.ts](file:///ssd0/git/kvdb-nodejs/src/query/projection.ts) 统一字段裁剪与 SQL/Mongo 下推还原逻辑；MongoDB 直接下推 `doc.<path>` 投影跳过大字符串 `value` 传输，SQLite/PG/MySQL 对 KV 宽表与 SchemaTable 使用原生 JSON 数组片段抽选（精确区分缺失与 `null` 且兼容 `softDelete` `_deletedAt` 标记）。
   - `FindQuery`/`FindOptions` 新增 `yieldEvery?: number` 支持 SQLite `findCursor` 周期性 `setImmediate` 事件循环让渡；新增 `table.explain(query)` 输出驱动、Query Cache、待刷批处理、物理列路由、Keyset 状态与目标 SQL/Filter 诊断。
   - 新增 [task051-pushdown-explain.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task051-pushdown-explain.test.ts)（4 项测试）。
2. **PG/MySQL 单列排序 Keyset 游标、自适应微批与 Blob 流式管道 (`TASK-052`)**:
   - 在 [schema-helpers.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/shared/schema-helpers.ts) 抽象 NULL-safe 单字段 `sort` + 主键 tiebreaker 键集分页谓词（精准适配 PostgreSQL `NULLS LAST/FIRST` 与 MySQL 默认空序），`PostgresDriver` / `PostgresSchemaTable` / `MysqlDriver` / `MysqlSchemaTable` 的 `findCursor` 彻底摆脱单字段排序 `OFFSET` 退化。
   - [batcher.ts](file:///ssd0/git/kvdb-nodejs/src/core/batcher.ts) 新增可选 `adaptive?: boolean`（默认 `false` 保持零破坏兼容）：空闲突发首写切为 `queueMicrotask`（~0ms 延迟），保持同 tick 合并。
   - [blob.ts](file:///ssd0/git/kvdb-nodejs/src/blob/blob.ts) 将 `putBlobStream` 升级为有界并发写池（`MAX_UPLOAD_CONCURRENCY = 4`）、`getBlobStream` 升级为双缓冲预取读管道。
   - 新增 [task052-cursor-adaptive-blob.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task052-cursor-adaptive-blob.test.ts)（4 项测试）。
3. **数组操作符 (`$all` / `$size`) 与 Redis 1-RTT 原生快路径 (`TASK-053`)**:
   - 跨引擎实现 `$all` / `$size` 解析、校验、JS 求值及 SQL/Mongo 编译（SQLite 外表限定 `json_each` 防列名遮蔽、PG `jsonb @>`、MySQL `JSON_CONTAINS`、Mongo 原生翻译）。
   - 在 [types.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/types.ts)、[redis-driver.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/redis/redis-driver.ts)、[lock.ts](file:///ssd0/git/kvdb-nodejs/src/lock/lock.ts) 与 [rate-limiter.ts](file:///ssd0/git/kvdb-nodejs/src/limiter/rate-limiter.ts) 落地单 RTT `SET NX PX` 与 Lua 锁/滑动窗口限流快路径，并为 `RedisDriver.findCursor` 补齐 `select` 投影。
   - 新增 [task053-array-ops-redis-fastpath.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task053-array-ops-redis-fastpath.test.ts)（3 项测试）。
4. **多驱动对比基准、Docker 5 引擎 CI 与实库零跳过验证 (`TASK-054`)**:
   - 新增 [docker-compose.test.yml](file:///ssd0/git/kvdb-nodejs/docker-compose.test.yml)、[.github/workflows/ci.yml](file:///ssd0/git/kvdb-nodejs/.github/workflows/ci.yml) 与 [bench-drivers.ts](file:///ssd0/git/kvdb-nodejs/bench/bench-drivers.ts)（`pnpm bench:drivers`），同步更新 [SPEC.md](file:///ssd0/git/kvdb-nodejs/docs/SPEC.md) 与 [BUILD.md](file:///ssd0/git/kvdb-nodejs/docs/BUILD.md)，并在 [driver-compliance.ts](file:///ssd0/git/kvdb-nodejs/test/compliance/driver-compliance.ts) 补充 5 引擎扩展算子/投影/排序游标合规用例。

---

## 3. 前次阶段交付归档 (`TASK-047` ~ `TASK-050` / `TASK-042` ~ `TASK-046`)

1. **P0 安全加固、内部表隔离与并发原子性修复 (`TASK-047`)**:
   - MongoDB 主表/SchemaTable、Redis、SQL 查询编译器/解析器（含 `CompareOp`、`parseSort`、`Number.isSafeInteger` 索引段、SQL 方言 JSON 路径单引号转义）、`Object.hasOwn` 原型污染拦截、MySQL `utf8mb4_bin` 排序规则及显式 `ESCAPE '|'`、Redis 去重前缀与连接串凭据脱敏全面加固。
   - 修复内部 `_kvdb_*`/`__kvdb_*` 协调表先于业务调用打开时被污染的问题（强制 `isInternal`、`cache=undefined`、`autoBatch=undefined`、`queryCache=false`）。
   - `LockManager.extend()` 校验 `curr.expiresAt > Date.now()` 防锁复活；`IdempotencyManager` 使用 `claimToken` 校验防过期执行器覆盖；`RateLimiter.consume()` 改用原子 `table.update()`，拒绝请求不污染计数。
   - 新增 [task047-security-concurrency.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task047-security-concurrency.test.ts)（8 项测试）。
2. **热路径性能、O(1) 缓存失效与指标精度升级 (`TASK-048`)**:
   - `Table` 写入与 `Cache.set()` 切换为 `serializeFast()`；Query Cache 改用 `_qce:<tableScope>` 单调递增 Epoch 实现 O(1) 逻辑失效，`dropTable()` 同步清理 Epoch；`Cache.readRaw()` 新增 `startVersion` 并发写防陈旧回填；`Table.getMany()` 接入缓存读通与回填；`Table.update()` 与 `WriteBatcher` 通过 `runWithActiveUpdateLock` 串行协同；`WriteBatcher` 背压改 `while` 循环；`MetricsCollector` 指标采样切至 `performance.now()` 精确记录亚毫秒延迟；修复 [bench-core.ts](file:///ssd0/git/kvdb-nodejs/bench/bench-core.ts) 配置笔误。
   - 新增 [task048-perf-cache-batch.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task048-perf-cache-batch.test.ts)（6 项测试）。
3. **全驱动流式游标、SQLite LRU、PubSub 与 Blob 升级 (`TASK-049`)**:
   - SQLite `getCachedStatement()` 升级为真 LRU；Postgres/MySQL 默认排序下 `findCursor`（KV 与 SchemaTable）升级为 Keyset 键集分页（`key > lastKey`），消除大表 `OFFSET` 性能退化；MySQL 补齐惰性 TTL 删除与 `openSchemaTable()` 并发 `GET_LOCK`/`RELEASE_LOCK`。
   - `PubSubManager` 采用可字典序排序的复合 `(timestamp, id)` `$or` 游标与单轮突发批处理循环，彻底解决同毫秒 >100 条漏投；`BlobStorage` 默认开启 `bypassCache: true` 防热点缓存污染，统一所有分块绝对过期时间，并新增 `putBlobStream` / `getBlobStream`。
   - 新增 [task049-streaming-pubsub-blob.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task049-streaming-pubsub-blob.test.ts)（4 项测试）。
4. **显式事务、安全查询扩展、Watch/Hooks 对齐与文档收口 (`TASK-050`)**:
   - 新增 `db.transaction(fn)` 跨表显式事务（基于 `AsyncLocalStorage` 透传 SQLite `SAVEPOINT`/PG/MySQL/MongoDB 会话，Redis 明确抛出 `KvdbUnsupportedError`），入事务前刷新微批并在提交后执行延迟缓存失效。
   - 新增 `$startsWith` / `$contains` / `$like`（严格字符串类型、SQL `ESCAPE '|'` 与 Mongo 转义正则防 ReDoS）及 `select` 字段点分投影；对齐 `Table.watch` 与生命周期钩子在 `update`/`updateRecord`/`setMany`/`deleteMany`/`delete`/`increment` 上的一致触发；`Queue` 支持 `jobId` 活跃任务去重、`pop()` 主动触发 `Cron` 下一周期与 `heartbeat()` 租约校验。
   - 同步更新 [SPEC.md](file:///ssd0/git/kvdb-nodejs/docs/SPEC.md)、[DECISIONS.md](file:///ssd0/git/kvdb-nodejs/docs/AI/DECISIONS.md)（`KD-24`）、[TASK_INDEX.md](file:///ssd0/git/kvdb-nodejs/docs/AI/TASK_INDEX.md) 及 `TASK-047`~`TASK-050` 任务书；新增 [task050-transactions-query-queue.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task050-transactions-query-queue.test.ts)（5 项测试）。

---

## 3. 前次任务归档 (`TASK-042` ~ `TASK-046`)

- **当前 Goal**: Milestone 4 全仓审计、安全并发加固、代码去重、语义一致性、最新数据库适配与真实 Docker 合规验证 (`TASK-042` ~ `TASK-046`)
- **当时验证**: 严格 TS 0 错误，42 个测试套件共 518 项测试 0 跳过（含 Docker 下 PG18 / MySQL 8.4 / Mongo 8 / Redis 8 与 SQLite）。

### 历史交付清单 (`TASK-042` ~ `TASK-046`)

1. **P0 安全与高并发原子性加固 (`TASK-042`)**:
   - 内部协调表（Lock/Idempotency/RateLimiter/Queue/PubSub）统一强制关闭 `cache` 与 `autoBatch` 并隔离外部用户钩子。
   - MongoDB 补齐 `_v + expiresAt` CAS、primitive key 校验及查询操作符包装；Redis 使用原子 `GET_WITH_PTTL_LUA` 与 `escapeRedisGlob`；MySQL/PostgreSQL/SQLite 次级键、表名、索引名全量校验。
   - 查询解析与序列化补齐深度/规模上限与原型污染阻断；`healthCheck()` 对连接串凭据脱敏；`@Cacheable`/`@CacheClear` 修复静态方法 Key 与 `requireCache` 预检。
   - 新增 [task042-p0-hardening.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task042-p0-hardening.test.ts)。
2. **代码去重与模块重构 (`TASK-043`)**:
   - 新增 [sqlite-utils.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/sqlite/sqlite-utils.ts)、[schema-helpers.ts](file:///ssd0/git/kvdb-nodejs/src/drivers/shared/schema-helpers.ts) 与 [soft-delete.ts](file:///ssd0/git/kvdb-nodejs/src/core/soft-delete.ts)，统一 SQLite 事务/Pragmas、SQL 标识符与默认字面量、Schema 表名与软删除包装逻辑，并对 `Table` 拆出独立私有辅助函数。
3. **核心语义一致性与生命周期修复 (`TASK-044`)**:
   - 修复 `softDelete` 对 `deleteMany`/`update`/`restore`（含数组与 TTL）/分页与 `count()` 的全覆盖；为 `Cache.wrap` 加入版本围栏防止并发写被过期回填覆盖；修复 `WriteBatcher` 保持等待 Promise 刷盘定时器不被 `.unref()` 中断、`KVDB.close()` 优雅排空后再标关闭、Cron Vixie OR 与 `$ne: null` 对齐。
   - 新增 [task044-semantics.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task044-semantics.test.ts)。
4. **最新数据库兼容、全驱动真流式与可观测性优化 (`TASK-045`)**:
   - MySQL 8.4/9.x 自动切换行别名 `AS new_row` UPSERT（保留 MariaDB 回退）及类型安全 JSON 标量表达式；PostgreSQL 18 `openSchemaTable` 增加 `pg_advisory_xact_lock` 并修复 JSONB 字符串标量二次反序列化；MongoDB 8 为主表添加 `expiresAt` 索引；MySQL/PostgreSQL/MongoDB/Redis 全量实现 `findCursor` 流式遍历；Redis 去除 10k `scanKeys` 截断并支持批量 `PTTL` 与亚毫秒 TTL；`MetricsCollector` 重构为 O(1) 环形缓冲并接入 `LockManager` 统计；`SqliteCacheStore` 补齐 `purgeExpired()`。
   - 新增 [task045-drivers-metrics.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task045-drivers-metrics.test.ts)。
5. **低性价比模块精简加固与五大最新驱动 Docker 合规验证 (`TASK-046`)**:
   - `PubSubManager` 增加并发轮询保护、`cache: false`、关闭后二次校验及同毫秒事件游标去重；`BlobStorage` 启用版本化分片 Key、有界并发 4、失败分片清理与 `softDelete` 互斥检查；`AutoIndexManager` 与 `collectFieldPaths` 支持查询路径去重、失败路径 `release()` 重试及跳过非 JSON 引擎。
   - 新增 [task046-low-roi-hardening.test.ts](file:///ssd0/git/kvdb-nodejs/test/unit/task046-low-roi-hardening.test.ts)。
   - 在 `postgres:18-alpine`、`mysql:8.4`、`mongo:8`、`redis:8-alpine` 与 Node.js v24 原生 `node:sqlite` 下跑通全套合规与实时端到端测试（518 passed / 0 skipped）。

---

## 3. 前次任务归档 (TASK-041-DEEP-PERFORMANCE-AND-STREAMING-OPTIMIZATIONS)

1. **SQLite 引擎底层参数极限调优 (`SqliteDriver` & `SqliteCacheStore`)**:
   - 在 WAL 模式下配置 `PRAGMA synchronous = NORMAL;`，消除每次写入强制 fsync，单点写性能在物理磁盘上提升至 30,000+ ops/s（内存直写达到 60,000+ ops/s）。
   - 启用 `PRAGMA mmap_size = 268435456;` (256MB 内存映射 I/O) 与 `PRAGMA cache_size = -64000;` (64MB 内存页缓存)，点查达到 77,000+ ops/s。
   - 启用 `PRAGMA temp_store = MEMORY;`，临时索引与排序直接保留在内存中，消除磁盘零碎 I/O。
2. **大数据流式游标遍历 (`Table.findCursor` & `Table.findRecordsCursor`)**:
   - `src/drivers/types.ts`: 在 `Driver` 与 `SchemaTableDriver` 契约中扩展 `findCursor` 异步流式规范。
   - `src/drivers/sqlite/sqlite-driver.ts`: 在 `SqliteDriver` 与 `SqliteSchemaTable` 中直连 `StatementSync.iterate()` 原生游标流水线。
   - `src/core/table.ts`: 实现 `findCursor(query)` 与 `findRecordsCursor(query)` 异步生成器，确保 10 万+ 行大数据扫描时堆内存恒定 O(1)，支持提早退出循环与软删除过滤。
3. **微批配置穿透修复与序列化性能分级 (`Table` & `serializer.ts`)**:
   - 修复 `Table` 构造函数二次解析导致 `autoBatch: false` 无法禁用的缺陷，打通紧凑直写（60,000+ ops/s）与微批聚合（80,000+ ops/s）双轨模式。
   - 在 `serializer.ts` 导出 `serializeFast()`，在保持深度防爆栈、循环引用与原型污染防线的同时，跳过递归字典序排序，序列化吞吐量提升 20%~30%。
4. **标准化生产级性能压测看板 (`bench/bench-core.ts` & `package.json`)**:
   - 新建 `bench/bench-core.ts` 并配置 `pnpm bench` 脚本，输出点查、点写、微批并发、磁盘 WAL 与流式游标高精度看板。
5. **全量回归与测试验证**:
   - 新建 `test/unit/streaming-and-perf.test.ts` 专属测试套件（7 个用例全部通过）。
   - `pnpm typecheck`: 严格类型检查 0 错误。
   - `pnpm test`: 323 个测试用例（32 个测试套件）100% 绿灯全量通过。
   - `pnpm build`: ESM、CJS 与 DTS 三重打包成功完成。
   - `pnpm examples`: 26 个实战示例 100% 全部顺利执行。
   - `pnpm bench`: 全量压测看板顺利输出。

---

## 3. 前次任务交付清单 (TASK-040-SECURITY-PERFORMANCE-AUDIT)

1. **原生 `StatementSync` 句柄全生命周期显式释放 (`SqliteDriver` & `SqliteSchemaTable`)**:
   - `src/drivers/sqlite/sqlite-driver.ts`: 引入统一的 `closeStatement` 与 `clearStatementCache` 辅助机制。
   - 在 `find()` / `count()` LRU 缓存淘汰最老语句时，显式调用底层 `stmt.close()` 释放 native C 堆上的 `sqlite3_stmt*` 句柄，消除高并发动态查询下的内存泄露隐患。
   - 在 `ensureIndex()`、`addKey()`、`addIndex()` 索引变更重置查询缓存，以及 `close()` / `dispose()` 关闭驱动与表时，全面显式释放预编译语句。
2. **嵌套事务回滚异常透传加固 (`SqliteDriver` & `SqliteCacheStore`)**:
   - 在 `runTransaction` 遇到嵌套事务保存点异常回滚时，为 `database.exec("ROLLBACK TO " + sp)` 增加防护性捕获，避免底层事务已被自动中断时次生抛出 "cannot rollback - no transaction is active"，确保原始业务错误 100% 完整抛出。
3. **查询解析网关级全局防原型污染 (`src/query/parser.ts`)**:
   - 在 `parsePath` 入口统一校验路径分段，直接拦截 `__proto__`、`constructor`、`prototype` 并抛出清晰的 `KvdbQueryError`。
   - 使得任何使用路径解析的语法（`where` 过滤、`sort` 排序、`increment` 字段运算、路径投影）均在 AST 编译源头获得免疫防护。
4. **SqliteCacheStore 并发与预编译语句性能增强 (`src/cache/stores/sqlite-store.ts`)**:
   - 补齐 `PRAGMA busy_timeout = 5000;`，使文件型缓存多进程/多 Worker 并发写入时获得与驱动层一致的等待重试容忍度。
   - 将 `deleteByPrefix` 从每次准备临时语句重构为预编译语句池持久化复用。
   - 在 `iterator` 游标遍历中引入 `try...finally`，确保用户提前 `break` 退出循环时即时关闭语句句柄。
5. **全量回归与专属测试套件**:
   - 在 `test/unit/node26-and-audit-optimizations.test.ts` 扩展 5 个专属单元测试，覆盖 LRU 淘汰安全、索引重置、解析器防原型污染拦截以及缓存存储资源管理。
   - `pnpm typecheck`: 严格类型检查 0 错误通过。
   - `pnpm test`: 316 个测试用例（31 个测试套件）100% 绿灯全量通过。
   - `pnpm build`: ESM、CJS 与 DTS 三重打包成功完成。
   - `pnpm examples`: 26 个实战示例 100% 全部顺利执行。

---

## 3. 前次任务交付清单 (TASK-039-MIGRATE-TO-NODE-SQLITE)

1. **驱动与缓存层全面直连 Node.js 原生 `node:sqlite`**:
   - `src/drivers/sqlite/sqlite-driver.ts`: 引入 `import { DatabaseSync, StatementSync } from "node:sqlite"`，彻底移除 `better-sqlite3`。
   - `src/cache/stores/sqlite-store.ts`: 引入 `DatabaseSync`，移除动态 `require("better-sqlite3")`。
   - 封装 `runTransaction` 解决 `node:sqlite` 缺失 `db.transaction()` 的局限：通过读取只读属性 `database.isTransaction` 自动判断嵌套层级，外层使用 `BEGIN IMMEDIATE` / `COMMIT` / `ROLLBACK`，嵌套层使用 `SAVEPOINT` / `RELEASE` / `ROLLBACK TO`，提供 100% 相同级别的事务安全性与自动回滚保障。
   - 统一将 `database.pragma(...)` 替换为原生的 `database.exec("PRAGMA ...")` 与 `database.prepare("PRAGMA ...").get()`。
2. **彻底移除外部依赖与编译许可**:
   - `package.json`: 彻底移除 `peerDependencies` 与 `peerDependenciesMeta` 中的 `better-sqlite3`，移除 `devDependencies` 中的 `better-sqlite3` 和 `@types/better-sqlite3`。
   - `package.json`: 彻底从 `pnpm.onlyBuiltDependencies` 移除 `"better-sqlite3"`，实现安装 0 编译步骤。
   - `tsup.config.ts`: 移除 `better-sqlite3` 外部依赖标记，配置 `removeNodeProtocol: false` 与 `platform: "node"`, `target: "node22"`，确保构建产物原生保留 `import from "node:sqlite"`。
3. **开发与测试工具链兼容加固**:
   - `vitest.config.ts`: 配置 `node-sqlite-loader` 虚拟插件，解决 Vite 5.4 在 Node 测试环境下未内置识别 `node:sqlite` 导致的 `Failed to load url sqlite` 问题。
   - `test/unit/sqlite-multikey.test.ts`、`test/unit/maintenance.test.ts`、`test/unit/kvdb.test.ts`、`test/e2e/sqlite-file-e2e.test.ts`、`test/unit/node26-and-audit-optimizations.test.ts`: 全面将 `better-sqlite3` 类型与断言对齐为 `node:sqlite` 的 `DatabaseSync`。
4. **全量回归验证 100% 通过**:
   - `pnpm typecheck`: 严格类型检查 0 错误通过。
   - `pnpm build`: ESM、CJS 与 DTS 三重打包成功完成。
   - `pnpm test`: 311 个自动化测试用例 100% 绿灯全量通过。
   - `pnpm examples`: 26 个实战示例 100% 全部顺利执行。

---

## 3. 前次任务交付清单 (TASK-038-DOCS-STANDARDIZATION-AND-CODE-CLEANUP)

1. **文档全量规范化与对齐升级**:
   - **`README.md` 全面翻新**: 补齐支持的 5 大数据库列表（SQLite, PostgreSQL, MongoDB, Redis, MySQL），补齐可选 peerDependencies 安装说明（增加 `ioredis`, `mysql2`），补齐 11 大核心生产特性与实战代码范式，更新 Node 26 认证与 Docker 合规验证状态。
   - **`docs/SPEC.md` 章节编号彻底消除冲突与规范化**: 将原先冲突的微批聚合重编号为 §17，并将后续章节（分布式锁、数值计算、限流、幂等、Cron、Keyv、软删除、PubSub、Blob、Metrics）严格重编号为 §18 ~ §27，形成 1 至 27 无缝连续的完整技术规格；更新 §13 明确 Redis 与 MySQL 在 Milestone 3 中已完成支持。
   - **`src/` 规范引用对齐**: 将 `src/index.ts`、`src/lock/`、`src/limiter/`、`src/idempotency/`、`src/schedule/`、`src/adapters/`、`src/pubsub/`、`src/blob/`、`src/metrics/` 中注释引用的 SPEC 章节编号全面更新至 §17 ~ §27。
   - **`docs/ARCHITECTURE.md` 架构图与认知目录树补全**: 驱动拓扑图补齐 Redis 与 MySQL；Cognitive Directory Map 与核心模块职责表全面收录 `queue/`, `lock/`, `limiter/`, `idempotency/`, `schedule/`, `adapters/`, `pubsub/`, `blob/`, `metrics/`；更新 `Driver` 契约 provider。
   - **`docs/AI/GOAL.md`、`TASK_INDEX.md` 同步修正**: 修正 Milestone 3 完成清单，将 TASK-026 ~ TASK-037 标记为 DONE，消除多处过时的任务状态。
   - **规范化 Task 档案**: 补齐 `docs/AI/tasks/TASK-037-NODE26-AND-PRODUCTION-AUDIT-OPTIMIZATIONS.md` 与 `TASK-038-DOCS-STANDARDIZATION-AND-CODE-CLEANUP.md`。

2. **代码冗余与重复逻辑清理**:
   - **`Table` 查询序列化去重 (`src/core/table.ts`)**: 移除重复实现的 `sortObject` 深度递归排序函数与 `canonicalQueryString` 中的 ad-hoc `JSON.stringify`，统一切换为复用 `src/core/serializer.ts` 中的高安全性、防原型污染且带递归深度守卫的 `stableStringify`。
   - **`MongoSchemaTable` 未使用参数清理 (`src/drivers/mongodb/mongodb-driver.ts`)**: 移除构造函数及调用方中从未使用过的 `private readonly db: Db` 属性，消除无用引用。
   - **`LockManager` 与 `PubSubManager` 死属性清理 (`src/lock/lock.ts`, `src/pubsub/pubsub.ts`)**: 移除实例内部存储但从不调用的 `private readonly db: KVDB` 冗余属性。
   - **`SqliteDriver` 冗余局部变量清理 (`src/drivers/sqlite/sqlite-driver.ts`)**: 移除 `delete()` 中多余声明但未使用的 `const pk = this.pkName`。
   - **MySQL 驱动无用引用清理 (`src/drivers/mysql/mysql-driver.ts`)**: 清理早期重构遗留的 AST 内存求值器（`evaluateQuery`, `sortDocuments`）、序列化器（`deserialize`, `serialize`）、连接错误与验证函数引用。
   - **各驱动契约与类型占位清理 (`src/drivers/types.ts`, `src/drivers/redis/redis-driver.ts`, `src/core/kvdb.ts`)**: 清理未使用的 `UpdateResult`、`MetricHook`、`PhysicalRecord` 引用；规范 `SchemaTableDriver` 的未消费泛型占位为 `_Value`。

3. **测试用例死代码清理与 TypeScript 严格模式 100% 达成**:
   - 全面清理 `test/unit/` 中 11 个测试文件内未使用的 import、解构变量与回调参数。
   - 验证 `tsc --noEmit --noUnusedLocals --noUnusedParameters` 全局严格检查 **0 警告、0 错误** 完美通过。

4. **全面回归验证保障**:
   - 全量 311 个自动化测试用例 100% 绿灯通过。
   - 官方 26 个实战示例 100% 正常运行。
   - 双格式（ESM + CJS + DTS）打包构建顺利完成。

---

## 3. 前次任务交付清单 (TASK-037-NODE26-AND-PRODUCTION-AUDIT-OPTIMIZATIONS)

1. **Node.js 26 生态升级与原生依赖编译配置 (`package.json`, `AGENTS.md`, `docs/AI/DECISIONS.md`)**:
   - `better-sqlite3` 升级至最新 `^13.0.3`，彻底解决 Node 26.12 上因 V8 API 变更（`GetPrototype` -> `GetPrototypeV2` 等）导致的 native compilation 失败问题。
   - 在 `package.json` 的 `pnpm.onlyBuiltDependencies` 中配置 `"better-sqlite3"`，确保现代 pnpm 环境顺利执行构建脚本。
   - 在 Node.js v26.12.1 环境下，311 个自动化测试与 26 个实战用例 100% 全绿通过。
2. **Pub/Sub 跨实例轮询 B-Tree 物理索引优化 (`src/pubsub/pubsub.ts`)**:
   - 在 `PubSubManager.ensurePolling()` 中自动为内部事件表建立 `timestamp` 物理索引 (`eventTable.ensureIndex("timestamp")`)。
   - 将每 50ms 轮询从无索引的“全表扫描”优化为原生 B-Tree 索引点查与范围扫描，显著降低底层数据库在高并发场景下的 CPU 与 I/O 消耗。
3. **`Table.increment` 属性路径白名单与防原型污染加固 (`src/core/table.ts`)**:
   - 在 `increment` 处理 `options.path` 时引入 `parsePath` 语法与字符集白名单校验（`/^[A-Za-z0-9_$-]+$/`）。
   - 强力校验并拦截 `__proto__`, `constructor`, `prototype` 等敏感属性名，彻底杜绝对象原型链篡改与属性注入隐患。
4. **Chunked Blob 100MB 单包上限与 DoS 防护 (`src/blob/blob.ts`, `src/blob/types.ts`)**:
   - `BlobOptions` 增加 `maxBlobSize?: number` 配置项（默认 100MB，支持 0/Infinity 关闭上限）。
   - 上传超大 Buffer 前快速执行长度校验并明确抛出 `KvdbError("CONFIG", ...)`，防止无界超大文件导致底层数十万分块写入击穿连接池与耗尽内存。
5. **针对性单元测试与回归保障**:
   - 新增 `test/unit/node26-and-audit-optimizations.test.ts`，涵盖全部 4 大加固维度的 7 项深度测试用例。
   - 全量 311 项测试套件 100% 绿灯，构建打包平稳。

---

## 4. 前次任务交付清单 (TASK-036-ADVANCED-PRODUCTIVITY-EXTENSIONS)

1. **逻辑软删除与数据恢复 (`src/core/table.ts`)**:
   - `softDelete: true` 配置开关：在所有数据库（SQLite 含 `:memory:`、PostgreSQL、MySQL、MongoDB、Redis）上统一实现逻辑软删除。
   - `table.delete(key)`：打上 `_deletedAt` 时间戳标记，常规 `table.get(key)`、`table.exists(key)`、`table.find()`、`table.count()` 默认全部自动过滤逻辑删除数据。
   - `includeDeleted: true` 穿透开关：允许在审计或管理后台读取已软删除的数据。
   - `table.restore(key)`：一键清除软删除标记，无缝恢复数据。
   - `table.hardDelete(key)`：物理底层抹除，绕过软删除。
   - `table.isDeleted(key)`：状态判断辅助方法。
2. **通用 Pub/Sub 与 Key 监听 (`src/pubsub/`, `src/core/table.ts`)**:
   - `db.pubsub()`：跨实例与进程内事件总线管理器，提供 `publish()` 与 `subscribe()`。
   - `table.watch("key", callback)` 与 `table.watch("*", callback)`：表级变更实时监听，精准捕获 `set` 与 `delete` 事件，支持 `subscription.unsubscribe()`。
   - 进程内毫秒级极速分发（基于 EventEmitter），多实例基于共享事件流持久化表安全轮询广播，天然隔离内部系统表并杜绝本地重复投递。
3. **大对象分块流式存取 (`src/blob/`, `src/core/table.ts`)**:
   - `table.putBlob(key, data, options)`：将超大二进制 Buffer、图片、PDF 或超大 JSON 自动切片为 256KB 分块存储，维护元数据 Manifest。彻底突破 MongoDB 16MB 单文档、MySQL `max_allowed_packet` 限制与 Redis/SQLite 大单键性能瓶颈。
   - `table.getBlobMeta(key)`：极速读取元数据清单（尺寸、分块数、Content-Type、时间戳），无需反序列化整包数据。
   - `table.getBlob(key)`：按顺序自动拉取所有分块并重组为原始 Buffer。
   - `table.deleteBlob(key)`：一键批量清理所有分块及元数据。
4. **内置可观测性指标与 APM 钩子 (`src/metrics/`, `src/core/kvdb.ts`, `src/core/table.ts`)**:
   - `db.getMetrics()`：实时获取运行健康指标快照，涵盖读、写、删吞吐量、缓存命中次数与未命中次数、缓存命中率（Hit Ratio）、运行秒数以及基于滑动窗口采样的响应延迟百分位数（`avgMs`, `p95Ms`, `p99Ms`, `maxMs`）。
   - `db.metrics.onMetric(hook)`：实时性能事件钩子，支持零胶水桥接至 Prometheus、OpenTelemetry、Datadog 或 StatsD。
   - `db.resetMetrics()`：支持按周期清零重新采样。

---

## 5. 前次任务交付清单 (TASK-035-UNIVERSAL-DEVELOPER-EXTENSIONS)

1. **分布式锁与互斥控制 (`src/lock/`)**:
   - `db.withLock<T>(key, fn, options)` 与 `db.acquireLock(key, options)`。
   - 提供基于独占 Token 的防误删保护、Auto-Heartbeat 自动续期守护、可配置租约 TTL 与超时重试等待。
2. **高频原子数值计算 (`src/core/table.ts`)**:
   - `table.increment(key, amount?, options?)` 与 `table.decrement(key, amount?, options?)`。
   - 原生支持标量纯数字累加与深层嵌套 JSON 属性路径原子修改，支持 `default` 与 `ttlMs`。
3. **高性能滑动窗口限流器 (`src/limiter/`)**:
   - `db.rateLimiter({ windowMs, limit })`。
   - 采用 99.9% 精度双窗口滑动加权估计算法，具备 `consume`、`check`、`reset`。
4. **接口与任务幂等性守护器 (`src/idempotency/`)**:
   - `db.idempotent<T>(key, fn, options)`。
   - 状态机设计（`pending` -> `resolved` / `rejected`），并发竞争自动折叠与等待首个请求。
5. **分布式 Cron 定时任务调度器 (`src/schedule/` 与 `Queue.schedule`)**:
   - 内置轻量零依赖 5 段标准 Cron 表达式解析器。
   - 扩展持久化队列：`queue.schedule`、`queue.unschedule`、`queue.listScheduled`。
6. **Keyv 标准生态适配器 (`src/adapters/keyv.ts`)**:
   - 暴露 `table.asKeyv()` 与 `createKeyvAdapter(table)`，完全符合社区标准契约。

---

## 6. 全局里程碑达成状态

- **Milestone 1 (多驱动核心与独立缓存体系)**: 100% 完成
- **Milestone 2 (动态多键与物理索引架构)**: 100% 完成
- **Milestone 3 (生产级功能扩展与生态演进)**: 100% 完成
- **TASK-038 (文档规范化与代码冗余清理)**: 100% 完成

---

## 7. 验证命令指南

```bash
# 1. 严格未使用类型与代码检查 (0 errors)
pnpm exec tsc --noEmit --noUnusedLocals --noUnusedParameters

# 2. 常规类型检查
pnpm typecheck

# 3. 打包构建
pnpm build

# 4. 本地单元测试套件 (311 tests 全部通过)
pnpm test

# 5. 官方全量实战示例运行 (26 个实战示例 100% 成功)
pnpm examples

# 6. 全驱动真实数据库合规测试 (跨 SQLite, Postgres, Mongo, Redis, MySQL)
pnpm test:compliance:all
```
