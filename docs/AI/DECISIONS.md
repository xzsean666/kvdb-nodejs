# DECISIONS.md — 关键设计与架构决策记录 (Key Decisions Log)

> 本文件记录了 KVDB SDK 架构演进过程中的所有核心决策（Architecture Decision Records）。
> 任何修改现有决策的行为必须在会话交接中记录充分理由。

---

## 基础架构决策 (Base Architectural Decisions)

### KD-1. 双层契约分离：`KVStore` 与 `Driver` 不合并
- **内容**：
  - 最低层 `KVStore`：Map 超集 + TTL，仅包含 `get/set/delete/has/clear/*Many/iterator`。用于 Cache 存储后端，也是 KV 语义的最小公约。
  - 富层 `Driver`：在 `KVStore` 之上增加统一 JSON 查询、前缀扫描、物理列映射、索引管理以及 `capabilities` 声明。
- **决策理由**：彻底解耦“极简 KV 缓存”与“富查询持久化存储”，避免“最低公分母陷阱”；Cache 无需负担复杂查询，Driver 无需负担多层缓存策略。

### KD-2. 查询用统一 IR/AST，每后端用 Visitor 下降
- **内容**：上层提供统一类 Mongo 风格查询语法，由 `query/parser.ts` 编译为后端无关的抽象语法树（AST），各后端通过 Visitor（SQLite Dialect、Postgres Dialect、Mongo Compiler）直接下降为原生查询表达式。
- **决策理由**：消除 SQL 字符串的二次解析往返（round-trip）；杜绝 SQL 注入；增加新后端只需实现单一 Visitor，不侵入通用查询逻辑。

### KD-3. 值的规范形态为 Canonical Text JSON
- **内容**：业务数据在写入底层驱动前，统一通过 `core/serializer.ts` 序列化为规范文本 JSON（键排序、稳定序列化），底层以文本形式存储或交给底层原生 JSON 引擎。
- **决策理由**：保证跨后端数据可移植性，确保不同驱动之间的数据编码一致，并将序列化逻辑集中在单一边界。

### KD-4. Cache 采用分层 Stores 模型与 SWR `wrap()`
- **内容**：`Cache({ stores: [memoryStore, sqliteMemoryStore, sqliteFileStore] })`，写穿所有层，读时从最高优先级逐层 fallback；提供 `wrap(key, fn, { ttl, refreshThreshold })` 原生支持 Stale-While-Revalidate。
- **决策理由**：装饰器缓存、查询缓存与业务层高频数据缓存全部复用同一套稳定高性能引擎。

### KD-5. 采用 TC39 标准装饰器（TS 5.x 原生）
- **内容**：严格使用 ECMAScript TC39 Stage 3 / TS 5.x 标准装饰器，不启用遗留的 `experimentalDecorators`；缓存 key 默认由 `类名 + 方法名 + stableStringify(args)` 生成，支持自定义 key builder。
- **决策理由**：`experimentalDecorators` 正在被 TypeScript 和生态废弃且签名不兼容，直接对齐现代语言标准保证未来长期兼容。

### KD-6. 绝不自己造连接池；基于能力标志（Capabilities）退化
- **内容**：连接池完全由各底层官方 driver（如 `pg.Pool`、`MongoClient`）自身管理，SDK 仅负责透传连接参数；通过 `DriverCapabilities`（如 `nativeTtl`、`jsonQuery`、`managesOwnPool`、`supportsTransactions`）决定是由核心模拟还是委托给原生数据库。
- **决策理由**：专业数据库连接池（心跳、重试、故障转移）极其复杂，自行维护风险极高且无额外收益；能力标志避免对非关系型数据库（如 MongoDB）强加关系模型假设。

### KD-7. 约定：`undefined` 不存储
- **内容**：调用 `set(key, undefined)` 在语义上等价于 `delete(key)`；缓存未命中统一返回 `undefined`。
- **决策理由**：对齐现代主流缓存库规范（如 lru-cache、cache-manager v7），避免 `null` 与“无值”的语义混淆。

### KD-8. 跨后端合规测试套件（严格对真实 DB 运行，不使用 Mock）
- **内容**：编写一套完整的跨驱动行为合规套件（`test/compliance/`），每个声明支持的数据库驱动必须在真实数据库实例中运行通过。
- **决策理由**：Mock 容易掩盖边界行为、类型转换差异和数据库特性 Bug，真实环境合规套件是防止抽象泄漏的唯一可靠手段。

---

## 真实物理 Schema Table 决策 (Physical Schema Decisions)

### KD-P1. 物理表按 Table 名隔离
- **内容**：每一个声明了 Schema 的 table 映射到独立的真实物理数据表（SQLite/Postgres）或独立的 MongoDB Collection，命名格式为安全转义加散列后缀（如 `kvdb_schema_<safeName>_<hash>`）；无 Schema 的普通 KV 表继续共享单张 `kvdb_kv` 物理表。
- **决策理由**：防止不同业务 table 的自定义列互相污染共享表结构；允许针对独立表建立专有索引与执行维护。

### KD-P2. `db.table()` 负责创建或重新打开
- **内容**：
  1. 首次带 Schema 声明调用并在首次操作时：在元数据表中查找 table schema registry；不存在则创建真实物理表、列和索引并持久化 schema；已存在则严格比对声明与持久化 schema。
  2. 后续进程仅需 `db.table("name")`：无 schema 参数时自动从 registry/物理元数据中还原 schema 定义。
- **决策理由**：保持极简的用户使用习惯，无需在应用启动时编写繁琐的 schema 注册代码，同时具备强类型校验与断电恢复能力。

### KD-P3. Schema Table 与普通 KV Table 严格区分
- **内容**：禁止将现有普通 KV 表通过声明 Schema 静默转换为物理表；禁止对已存在的 Schema Table 使用空 Schema 降级为普通 KV 表。
- **决策理由**：防止由于误配置导致底层存储模型混淆和数据损毁，任何结构模型变更必须通过显式迁移。

### KD-P4. 列类型使用跨后端逻辑类型
- **内容**：首期支持五种标准跨后端逻辑类型：
  - `string` -> SQLite `TEXT` / Postgres `TEXT` / Mongo `string`
  - `integer` -> SQLite `INTEGER` / Postgres `BIGINT` / Mongo `int64` (限制为 JS 安全整数)
  - `number` -> SQLite `REAL` / Postgres `DOUBLE PRECISION` / Mongo `double`
  - `boolean` -> SQLite `INTEGER (0/1)` / Postgres `BOOLEAN` / Mongo `boolean`
  - `json` -> SQLite `TEXT` / Postgres `JSONB` / Mongo `object/array`
- **决策理由**：避免引入如 JS `bigint`、`Date` 等在不同数据库中解析和序列化行为不一致的复杂类型，保障跨后端确定性。

### KD-P5. 索引声明作为 Schema 的一等公民
- **内容**：单列索引直接在列定义中声明（`index: true` 或 `{ name, unique }`）；联合索引在表级 `schema.indexes` 中声明；驱动负责按数据库语法幂等创建索引。
- **决策理由**：物理列必须具备索引能力才能支撑高吞吐业务查询，内聚在 schema 中确保创建和迁移的一致性。

### KD-P6. 动态多键（Multi-Key）与原生索引优先原则
- **内容**：在实际工程中，用户无需在高频查询路径上深挖 JSON 内部属性，而是显式按需增加物理检索 Key（如 `blockNumber`, `chainId`, `status`）。一条记录可定义多个不同类型的检索 Key；`value` 仅作为纯净业务载荷（Payload）读写；搜索直接命中底层数据库针对 Key 建立的原生 B-Tree 索引。
- **决策理由**：消除在文本 JSON 内部执行低效函数扫描（如 `json_extract`）的性能损耗，充分发挥 SQLite/PG/Mongo 的原生索引与列级过滤性能。

### KD-P7. 随时动态增加检索 Key（Dynamic Key Evolution）
- **内容**：支持在应用运行时随时向已有 Table 动态增加新的 Key（列）并幂等创建索引（如 `table.addKey("status", { type: "string", index: true })`），驱动自动安全执行 DDL 扩展（如 `ALTER TABLE ADD COLUMN`），已存在的数据自动兼容。
- **决策理由**：保证业务迭代过程中无需停机执行复杂的手工 SQL 迁移，贴合 KV 数据库天然的动态演化需求。

---

## 运行配置与命名决策 (Operational & Config Decisions)

### KD-CFG1. 官方包名
- **决策**：统一使用 **`kvdb-sdk`**。

### KD-CFG2. 物理 Key 组合规范
- **决策**：格式为 `<tablePrefix><namespace>:<userKey>`。
  - `:` 字符不允许出现在 `tablePrefix` 和 `namespace` 中；
  - `userKey` 允许包含任意 `:` 字符。

### KD-CFG3. 数据库连接生命周期
- **决策**：**自动延迟建连（Lazy Connect）**。用户实例化 `new KVDB(...)` 后无需显式等待 `connect()`，在执行第一个读写/查询操作时自动触发建连并缓存连接。

---

## 安全、性能与逻辑健全性决策 (Audit Hardening Decisions)

### KD-SEC1. SQL 标识符严格 ANSI 转义与防御性校验
- **内容**：
  1. 列名、主键名、索引名在 SQLite 和 PostgreSQL 下统一采用 ANSI 双引号转义 `"${ident}"`，全面支持 SQL 关键字列（如 `order`, `group`, `user`, `select`, `from`）作为物理列名。
  2. 标识符名称与查询路径分段严格限制在白名单字符集 `/^[A-Za-z0-9_$-]+$/`，彻底隔绝通过动态 JSON 路径或复合索引名称拼接引发的 SQL/Query 注入漏洞。
  3. 全面拦截原型链污染攻击与系统保留键（`__proto__`, `prototype`, `constructor`, `_id`, 大小写无关过滤）。
  4. 保证 Schema 演化安全约束：在已有表动态添加非空列（`nullable: false`）时，强制要求提供默认值（`default`），从根本上避免已有非空表 DDL 扩展失败导致进程崩溃。

### KD-PERF1. 高并发防御与热点语句预编译缓存
- **内容**：
  1. `Cache.wrap()` 引入并发未命中合并机制（In-flight Miss Collapsing）：对同一 Key 的并发穿透请求复用同一个执行 Promise，彻底消除缓存击穿与惊群效应（Thundering Herd / Cache Stampede）。
  2. `SqliteSchemaTable` 实现 Prepared Statement 预编译语句缓存机制（覆盖 `get`, `delete`, `upsert`, `getBy`），并在执行 `addKey` / `addIndex` 等 DDL 扩展时实现动态安全失效，大幅提升物理多键表的 CRUD 与高频索引点查吞吐（吞吐提升 5x-10x）。
  3. `AutoIndexManager` 引入容量上限保护（`maxTracked` 默认 10,000 条）与 FIFO 淘汰策略，防止应用端生成任意动态查询路径时造成无界内存增长与内存泄漏。

### KD-LOGIC1. Schema Table 全功能对齐与全局生命周期统一
- **内容**：
  1. `Table.update`、`getMany`、`setMany`、`deleteMany` 全面适配物理 Schema 表；其中 `update` 原生调用 `SchemaTableDriver.updateRecord` 在行级独占锁（SQLite 立即事务 / Postgres `FOR UPDATE` / Mongo CAS）下原子更新，确保与普通 KV 表行为 100% 对齐。
  2. Schema Table 的点查与写入完整集成 Hook 插件生命周期（`beforeRead`, `afterRead`, `beforeWrite`, `afterWrite`）以及独立命名的点查缓存（`schema:${schemaName}:${key}`），彻底解决普通表与 Schema 表的缓存键碰撞问题。
  3. 全局 TTL 清理闭环：`KVDB.purgeExpired()` 升级为全局跨表清理，自动遍历 `kvdb_schema_registry` 中所有物理 Schema 表并统一清理过期数据。

### KD-SEC2. 全系统标识符严格转义、原型链安全与分页边界断言
- **内容**：
  1. `PostgresSchemaTable` 与 `SqliteCacheStore` 对所有物理表名与列名强制加双引号 `"${table}"`，彻底杜绝保留关键字冲突。
  2. `applyPatch` 与 `parseWhere` 严格阻断 `__proto__` / `constructor` / `prototype` 键。
  3. `parseFindOptions` 严格约束 `limit` 与 `offset` 为非负安全整数。
  4. `AutoIndexManager` 对已索引路径引入硬上限（`maxIndexed` 200 项），防止无界内存泄漏与恶意 DDL 风暴。

### KD-PERF2. 跨驱动物理 Schema 批量操作与 PG 流式游标分页
- **内容**：
  1. `PostgresSchemaTable` 与 `MongoSchemaTable` 实现驱动级 `setRecords` / `deleteRecords` 批量契约，利用事务单批多行插入（或 bulkWrite）与 `IN / ANY` 条件单网络往返处理批量请求，消除逐条往返网络放大的性能惩罚（吞吐提升 10x~100x）。
  2. `PostgresDriver.iterator` 改造为基于主键 B-Tree 索引的 Keyset 批量分块流式分页拉取，消除一次性全量加载造成的 Node.js 内存爆炸与 OOM 风险。

### KD-PERF3. 写入热路径序列化器 GC 瘦身与 Hook 零开销快速路径
- **内容**：
  1. `core/serializer.ts` 消除正常序列化流程中不必要的 `path` 字符串模板拼接与冗余数组创建，显著减轻 V8 堆垃圾分配。
  2. `Table` 访问生命周期钩子时引入 `has(hook)` 同步守卫，未启用插件场景下完全避免 payload 对象堆分配与 Promise 调度开销。
  3. 自动索引构建 `ensureIndex` 从查询读路径中解耦为非阻塞异步后台构建，杜绝查询长尾抖动。

---

## 微批处理与写聚合决策 (Auto Batch & Coalescing Decisions)

### KD-BATCH1. 两层聚合正交设计 (coalesce & sqlAggregation) 与 Multi-Key 增量合并
- **背景与理由**：
  批处理存在两类截然不同的应用需求：一类是高频热点写入（计数器、日志快照），追求极大吞吐量与消除 Postgres MVCC 死元组；另一类是事务审计与 CDC 流水（Debezium/触发器），要求不折叠中间状态。同时在 Multi-Key 物理表中，多次更新可能分别涉及不同二级列。
- **决策内容**：
  1. **正交双层配置**：
     - `coalesce: boolean`（默认 `true`）：控制应用内存队列是否进行同 Key 覆盖写与写删抵消。
     - `sqlAggregation: boolean`（默认 `true`）：控制底层下发是拼装为单条 multi-row SQL 还是在单事务内循环独立 Prepared Statement。
  2. **Multi-Key 增量浅合并**：
     在 `coalesce: true` 下，同一微批内同 Key 多次写入时，对二级索引键 `keys` / `columns` 执行增量浅合并（`mergedKeys = { ...existing.keys, ...newItem.keys }`），并严格过滤 `__proto__` / `constructor` / `prototype`，确保多列索引不丢失且免疫原型链污染。

### KD-BATCH2. PostgreSQL 交叉行锁死锁消除（主键确定性排序）与优雅停机
- **背景与理由**：
  PostgreSQL 在并发执行多行 `INSERT ... ON CONFLICT DO UPDATE` 时，会对每一行获取行级排他锁。如果不同事务/批次中的行顺序不一致，极易发生 `deadlock detected` 导致事务被强制回滚。此外 Node.js 服务端需要防范停机丢数据。
- **决策内容**：
  1. **主键严格确定性排序**：下发至 Postgres（以及 SQLite）底层批处理前，必须对待提交数据按主键（字典序/数值序）严格升序排序，使所有连接与事务获取行锁的方向永远单调递增，数学上彻底根除交叉死锁。
  2. **优雅停机与进程守护**：`WriteBatcher` 内部使用 Node.js `timer.unref()` 避免阻塞进程自然退出；`KVDB.close()` 自动遍历并排空所有活跃 Table 的批缓冲区，确保在进程停机前数据 100% 持久化。
  3. **容量背压保护**：引入 `maxBufferSize`（默认 `maxBatchSize * 10`），当未排空条目超限时触发同步背压立即强制排空，防止突发流量挤爆堆内存。

### KD-BATCH3. 同 Key 并发读改写内存直通与防击穿一致性保证
- **背景与理由**：
  并发调用 `table.update(k, fn)` 时，如果 Key 尚在异步查询 DB 途中，后来的并发调用可能读到旧快照导致丢失更新；若 Key 已在微批队列中，再查 DB 属于无效 I/O 且会读到脏旧值。
- **决策内容**：
  1. **内存直通（In-Memory Fast-Path）**：`table.update` 优先检查 `writeBatcher.getPending(k)`。若已存在待写条目，直接在内存中同步提取最新值计算，实现 0 次 DB 往返与本地单线程严格原子合并。
  2. **初次查询防击穿 Promise 链**：若 Key 正在被首个 `update` 从 DB 异步读取，后继并发 `update` 自动排队接入该 Key 的在途 Promise 链，等数据返回后串行执行更新，杜绝丢失更新。
  3. **读己之写（RYW）保障**：`table.get` / `getMany` / `find` 在读取前，先检测并执行 `flush()`（或针对点查直接内存直通命中），杜绝读到旧数据。

### KD-BATCH4. 严格保序流水线与并发 Flush 屏障防穿透
- **背景与理由**：
  在 `coalesce: false` 严格保序模式下，若将操作拆分为 sets 与 deletes 集合，会导致先删后写的顺序被倒置为先写后删，引起数据丢失；并发调用 `table.flush()` 时，若后唤醒的调用者因队列被清空而误判提前返回，会导致落盘屏障失效。
- **决策内容**：
  1. **统一操作流（Unified Op Stream）**：当 `coalesce: false` 时，导出保序 `operations: BatchOpItem[]` 操作流，驱动层按时序逐条执行写与删，彻底根除顺序倒置。
  2. **Sequence/Generation 屏障锁**：以单调递增的批次序列号记录每次 `flush()` 调用时的目标版本，确保并发调用方等待其所属批次真正完成持久化后才返回。
  3. **零异常吞没守则**：批次落盘失败时，错误不仅分发给每条调用的 reject，同时向外重新抛出，确保 `await table.flush()` 如实感知写失败。

### KD-BATCH5. Table 单例缓存治理与 In-Flight Snapshot 穿透读
- **背景与理由**：
  频繁调用 `kvdb.table(ns)` 会导致 Table 实例无界增长并堆积在全局集合中引发内存泄漏（OOM），且多实例隔离导致跨函数调用的 RYW 失效；批处理写库期间全局阻塞所有 `table.get` 会引发不相干读请求的严重延迟毛刺。
- **决策内容**：
  1. **Table 实例单例化缓存**：`KVDB` 内部使用 `tableCache: Map<string, Table>` 对标准命名空间进行单例复用，根治无界内存泄漏，并确保整个进程内同命名空间共享微批缓冲与 100% 跨调用 RYW。
  2. **In-Flight Snapshot 穿透读**：批处理执行期间将正在落盘的快照维护为 `inFlightSnapshot`。点查 `get(k)` 优先命中 pending 与 in-flight 内存层（0-RTT 直读）；对于不相干的 Key 直接放行读取底层 DB/Cache，杜绝全局读阻塞。

### KD-18. 彻底迁移至 Node.js 内置原生 node:sqlite 并移除 better-sqlite3 外部依赖
- **背景与理由**：
  Node.js 在 v22.13.0+ / v24+ / v26+ 中已将内置的 `node:sqlite` (`DatabaseSync`) 提升为无 flag 开箱即用的原生同步 SQLite 引擎。使用第三方 `better-sqlite3` 需要面对 node-gyp C++ 原生编译、Python/编译器环境依赖、Docker/Alpine/跨平台二进制预构建失败以及 Node.js 大版本 V8 ABI 变更等维护成本。经过全方位性能与能力调研，`node:sqlite` 的执行吞吐量与 `better-sqlite3` 相当，且完全满足 KVDB 的所有功能诉求。
- **决策内容**：
  1. **驱动与缓存全面直连 `node:sqlite`**：将 `SqliteDriver` 和 `SqliteCacheStore` 彻底重构为基于 Node 原生 `DatabaseSync` 与 `StatementSync`，彻底移除 `better-sqlite3`。
  2. **内置事务调度器抹平缺失 API**：由于 `DatabaseSync` 不提供高阶 `db.transaction()` 方法，在驱动层与缓存层实现自动嵌套感知事务执行器：顶层启用 `BEGIN IMMEDIATE` / `COMMIT` / `ROLLBACK`，嵌套层使用 `SAVEPOINT` / `RELEASE` / `ROLLBACK TO`，并利用只读属性 `database.isTransaction` 自动判断嵌套层级。
  3. **Pragma 执行统一化**：将原先的 `database.pragma(...)` 统一转换为 `database.exec("PRAGMA ...")`。
  4. **完全移除外部依赖与构建限制**：从 `package.json` 的 `peerDependencies`、`devDependencies` 中彻底删除 `better-sqlite3` 与 `@types/better-sqlite3`，并从 `pnpm.onlyBuiltDependencies` 中移除 `"better-sqlite3"`，实现 SQLite 后端**零外部依赖、零 C++ 编译、免安装 peerDep 开箱即用**。

### KD-20. 引擎级性能极限调优、大数据流式游标与微批配置穿透修复
- **背景与理由**：
  1. 默认 SQLite WAL 模式下沿用 `synchronous = FULL` 会在每次事务提交时强制触发 fsync，导致单点写入吞吐受限于磁盘旋转/闪存同步延迟；而 SQLite 官方指出在 WAL 模式下 `synchronous = NORMAL` 完全杜绝数据库损坏，且吞吐可提升数倍。此外，默认 2MB cache 与缺少 mmap 限制了热点读取性能。
  2. 针对大数据量（10万+ 行）扫描，原 `find()` 一次性将全部数据反序列化为数组载入 V8 堆内存，极易造成堆内存暴涨与 GC 停顿（OOM）。
  3. 原 `Table` 构造函数二次调用 `resolveAutoBatchOptions`，导致当用户显式传递 `autoBatch: false` 时被意外重置为开启状态，导致单点紧凑写入被强制挂起 20ms 等待微批窗口。
- **决策内容**：
  1. **SQLite 性能 Pragma 全面调优**：
     - 文件库在 WAL 模式下统一启用 `PRAGMA synchronous = NORMAL;`，实现单点写性能跃升至 30,000+ ops/s。
     - 开启 `PRAGMA mmap_size = 268435456;` (256MB 内存映射) 与 `PRAGMA cache_size = -64000;` (64MB 内存页缓存)，点查直读虚拟内存映射（77,000+ ops/s）。
     - 启用 `PRAGMA temp_store = MEMORY;`，彻底杜绝磁盘临时文件碎片。
  2. **大数据流式游标遍历 (`findCursor` & `findRecordsCursor`)**：
     - 在 `Table` 与驱动层新增异步生成器 `findCursor` 与 `findRecordsCursor`。
     - 底层直连 `StatementSync.iterate()` 游标流水线，实现恒定 O(1) 堆内存流式读取，杜绝大查询 OOM。
  3. **微批配置穿透与序列化快路径**：
     - 修正 `Table` 构造函数对 `autoBatch: false` 的穿透识别，支持单点直写（60,000+ ops/s）与并发写聚合（80,000+ ops/s）双轨并行。
     - 导出 `serializeFast()`，在保持深度限制、环形引用与原型污染防线的同时跳过 O(N log N) 递归键排序，序列化提速 20%~30%。
  4. **建立基准看板 (`bench/bench-core.ts`)**：
     - 集成高精度压测套件 `pnpm bench`，涵盖点写、点读、微批聚合、磁盘 WAL 与流式游标耗时度量。







---

### KD-21. 全栈安全纵深防御与内部表隔离策略 (`TASK-042`)
- **背景与理由**：
  全面审计发现：锁、幂等键、速率限制器、任务队列、Pub/Sub 等内部协调表默认继承点查缓存或直接暴露于用户层语义下，且 MongoDB CAS、Redis glob `SCAN`、SQLite/MySQL/Postgres 次级键列名及 `@Cacheable` 静态方法缓存键存在并发竞态或注入隐患。
- **决策内容**：
  1. **内部协调表强制隔离**：`LockManager`、`IdempotencyManager`、`RateLimiter`、`Queue`、`PubSubManager` 创建内部表时强制指定 `{ autoBatch: false, cache: false, internal: true }`，绝不读入陈旧点查缓存。
  2. **原子性原语加固**：MongoDB 引入 `_v` + `expiresAt` CAS；Redis 使用 `GET_WITH_PTTL_LUA` 与 `escapeRedisGlob`；Lock/Idempotency 凭 `token` / `claimToken` 校验归属后再写入或释放。
  3. **输入与解析边界防线**：`parseWhere`、`parseColumnField`、`parseSort` 增加最大递归深度 (64)、`$in/$nin` 上限 (10,000)、纯对象断言及 `__proto__`/`constructor`/`prototype` 拦截；`KVDB.healthCheck()` 对错误 URL 中的凭据自动脱敏。

### KD-22. WriteBatcher 活跃计时器保持 ref 与实时语义一致性 (`TASK-044`)
- **背景与理由**：
  对 `WriteBatcher.timer` 使用 `.unref()` 会导致使用顶层 `await` 或短生命周期 CLI 脚本在等待 `await table.set(...)` 落盘期间，因事件循环中无其他活跃句柄而触发 Node.js 退出码 `13 (Detected unsettled top-level await)`，引发数据静默丢失。
- **决策内容**：
  1. 区分“守护轮询定时器”（如 `ttlCleanupIntervalMs`、`PubSub` poll，应 `.unref?.()`）与“用户 Promise 等待的刷盘定时器”（`WriteBatcher.timer` 必须保持 ref，直到批处理提交完成才清除）。
  2. `KVDB.close()` 先并发刷盘清空所有活跃 `Table`，再置 `closed = true` 并关闭缓存与驱动。
  3. 修复 `softDelete`、`Cache.wrap` 版本围栏、`Cron` Vixie OR 日期解析与 `$ne: null` 跨引擎 SQL/内存评估一致性。

### KD-23. 最新数据库版本适配（MySQL 8.4/9.x, PG 18, Mongo 8, Redis 8）与全驱动真流式 (`TASK-045` & `TASK-046`)
- **背景与理由**：
  MySQL 8.4/9.x 已弃用 `INSERT ... ON DUPLICATE KEY UPDATE col = VALUES(col)`（产生 Warning 1287），且早先版本 `findCursor`、`PostgresDriver` JSONB 字符串二次解析、Redis 10,000 Key `scanKeys` 截断与低 ROI 扩展模块（PubSub/Blob/AutoIndex）存在真实环境隐患。
- **决策内容**：
  1. **MySQL 8.4/9.x 兼容**：`MysqlDriverFactory.connect()` 探测版本并对 MySQL >= 8.0.20（非 MariaDB）启用行别名语法 `AS new_row ON DUPLICATE KEY UPDATE col = new_row.col`，`MysqlDialect` 使用 `JSON_TYPE` 护栏类型转换；`MysqlDriver` 与 `MysqlSchemaTable` 均实现分块流式 `findCursor`。
  2. **Postgres / Mongo / Redis 流式与稳定性升级**：Postgres `openSchemaTable` 在事务内使用 `pg_advisory_xact_lock` 并修复 JSONB 字符串标量反序列化；Mongo 为主表补充 `{ expiresAt: 1 }` 索引；所有 5 大驱动全量实现真流式 `findCursor`；Redis 取消 `scanKeys` 10k 截断并流式处理 `SCAN` 批次及保留 `PTTL`。
  3. **低性价比模块收敛与加固**：`PubSubManager` 增加重入轮询锁与同毫秒去重游标；`BlobStorage` 启用版本化分片 Key、有界并发 (4)、失败回滚清理并禁止与 `softDelete` 混用；`AutoIndexManager` 支持查询去重、非 JSON 后端跳过与失败路径重入。

### KD-24. Milestone 5 全面优化升级架构决策 (`TASK-047` ~ `TASK-050`)
- **背景与理由**：
  在保障 `autoBatch: true` 零破坏兼容（选项 A）的基础上，彻底解决 P0 并发与边界缺陷、消除序列化与 Query Cache 失效性能瓶颈、消除 PG/MySQL 大表 `findCursor` 的 `OFFSET` $O(N^2)$ 扫描退化，并补齐显式事务、`select` 投影及安全字符串查询能力。
- **决策内容**：
  1. **O(1) Query Cache Epoch 逻辑失效**：引入表级单调版本号 `_qce:<tableScope>`，写入/删除/清空/删表时直接自增版本后缀；彻底消除传统 `deleteByPrefix` 触发的 `MemoryStore` 全表扫描或 Redis `SCAN`，保持旧条目依赖 TTL 自然淘汰。
  2. **显式事务 `db.transaction()` + `AsyncLocalStorage` 透传**：无需改动现有 `Table` 方法签名即可在 SQLite（串行异步锁 + `SAVEPOINT` 嵌套）、PostgreSQL、MySQL、MongoDB 中自动绑定当前事务连接/会话；Redis 显式抛出 `KvdbUnsupportedError`。进入事务前先刷新批处理队列，事务内写入绕过微批直达事务连接，仅在事务提交成功后触发缓存失效。
  3. **全驱动高性能游标与流式传输**：PG/MySQL 默认排序下的 `findCursor` 切换为 Keyset 键集分页（`key > lastKey`），彻底消除深分页 `OFFSET` 性能坍塌；SQLite 语句池升级为真 LRU；Blob 新增 `bypassCache`（默认 `true`）及 `putBlobStream`/`getBlobStream` 流式存取。
  4. **安全字符串查询操作符与字段投影**：新增 `$startsWith`/`$contains`/`$like` 与 `select` 点分路径投影。SQL 侧强制类型探测与 `ESCAPE '|'`，Mongo 侧对用户输入正则元字符全量转义以阻断 ReDoS 攻击；查询编译器校验合法 `CompareOp` 与 `Number.isSafeInteger` 索引段。

### KD-25. Milestone 6 极致性能下推、原生快路径与多驱动 Docker 验证架构 (`TASK-051` ~ `TASK-054`)
- **背景与理由**：
  在保障跨 5 大数据库零破坏与语义一致的基础上，进一步消除宽文档序列化/反序列化冗余、带排序深分页 `OFFSET` 退化、低并发微批尾延迟、Blob 串行流瓶颈与 Redis 多往返延迟，并补齐自动化多引擎合规与对比基准。
- **决策内容**：
  1. **`select` 驱动级下推与语义兜底**：MongoDB 投影直达 `doc.<path>` 跳过大字符串 `value` 传输；SQLite/PG/MySQL 利用原生 JSON 片段数组只抽选定路径，并严格区分“路径缺失”与 `null`，同时 `Table` 保留 `projectValue` 与 `_softDeleted` 兜底对齐。
  2. **NULL-safe 单列排序复合 Keyset 游标**：PG/MySQL 对单字段 `sort` + 主键 tiebreaker 生成 NULL 语义严格一致的逻辑析取谓词（考虑 PG `NULLS LAST/FIRST` 与 MySQL 默认空序），消除深分页 `OFFSET`；多字段复合排序回退 `OFFSET` 保证通用准确。
  3. **可选 `adaptive` 微批与 Blob 流式管道**：`WriteBatcher` 新增 `adaptive?: boolean`（默认 `false` 保持零破坏兼容），开启后空闲首写走 `queueMicrotask` 实现 ~0ms 延迟与同 tick 合并；`putBlobStream` / `getBlobStream` 引入有界并发写与双缓冲预取读。
  4. **查询 `$all`/`$size` 与 Redis 原生 Lua 快路径**：统一跨引擎 `$all`/`$size` 数组能力并暴露 `table.explain(query)`；通过可选驱动接口让 `LockManager`/`RateLimiter` 在 Redis 上自动切换单 RTT Lua 快路径。

### KD-26. Milestone 7 全面审计修复、模块拆分、热路径消除与子路径工程化 (`TASK-055` ~ `TASK-058`)
- **背景与理由**：
  项目自评发现若干隐患：`table.ts` (2273 行) 与四大驱动单文件过于庞大违背 `AGENTS.md` §2；PG/MySQL 对 JSON 数值路径排序及单列 Keyset 游标按文本比较导致 `"10" < "2"`；Redis 下 `PubSubManager` 走 50ms `SCAN` 轮询；`SchemaTable` / `softDelete` 的 `getMany` 退化为 N+1；Plugin Hooks 在 `setMany`/`getMany`/`find`/SchemaTable 覆盖不对称；`softDelete` `delete()` 缺少更新锁；`README.md` 与 `package.json` 存在工具链及示例漂移。
- **决策内容**：
  1. **类型感知 JSON 排序与游标**：`SqlDialect.sortTarget` 在 PG 上采用 `NULLIF(jsonb_target, 'null'::jsonb)` 与 `::jsonb` 参数绑定、在 MySQL 上采用 `NULLIF(JSON_EXTRACT(...), CAST('null' AS JSON))` 与 `CAST(? AS JSON)` 绑定（并支持显式 `SortSpec.type`），确保数值排序与 Keyset 分页完全对齐 SQLite/Mongo/Redis。
  2. **热路径与原生 Redis Pub/Sub**：`Driver` 扩展可选 `nativePublish`/`nativeSubscribe`，`RedisDriver` 通过懒创建独立 `duplicate()` 订阅连接消除 50ms `SCAN` 轮询；`SchemaTableDriver` 新增 `getRecords(keys)` 并在 `Table.getMany()`、`flushSchemaBatch`、`softDelete deleteMany()` 全面批量化。
  3. **Hook 一致性与原子软删除**：`softDelete` `delete()` 与 `restore()` 纳入 `runWithActiveUpdateLock` 与原子 `update`/`updateRecord`；`beforeWrite`/`afterRead`/`beforeQuery`/`afterQuery` 在批读写与 Schema 表路径完整对齐（通过内部 `streamRawCursor` 避免 `QueryCache` 二次解密）。
  4. **认知驱动拆分与子路径导出**：拆出 `table-query.ts`、`table-mutations.ts` 与四引擎 `*-schema-table.ts`，配置 `kvdb-sdk/cache`、`kvdb-sdk/sqlite` 等 9 个子路径导出，修正 `README.md`、`BUILD.md`、`examples/21` 及 `package.json`。

### KD-27. 全仓安全/性能/功能性深度审计与全模块全面修复 (`TASK-059` ~ `TASK-063`)
- **背景与理由**：
  全面审计暴露若干深层正确性与安全隐患：`$like` 正则化引发的 ReDoS、非 JSON 查询操作数与嵌套 `$` 注入、PostgreSQL 异构 `$in` 数组转型失败、`WriteBatcher.clear()` 回退 `completedSeq`、`skipCache` 在微批中未生效、缓存回填写入竞态、`SQLite` 事务与外部并发交错、PG `setMany` 重复键触发 `21000`、`Queue` 周期调度二次触发及 `Worker`/`BlobStorage`/`LockManager`/`PubSubManager`/`IdempotencyManager` 边界竞态。
- **决策内容**：
  1. **查询与反序列化零信任边界**：禁用前缀 `$` 嵌套字段路径、拒绝 `RegExp`/`Function`/`NaN`/`Infinity`/循环查询操作数、`matchSqlLike` 线性双指针匹配取代正则、`compareValues` 严格类型分组实现全序传递性、PostgreSQL `$in`/`$nin` 按 JS 原始类型拆分绑定，保持现有单元测试允许的字段内 `$` 与应用侧 `_deletedAt` 往返语义。
  2. **核心一致性与驱动事务安全**：引入 per-key 单调写版本号保护缓存回填、`WriteBatcher` 严格单调完成序号与 `skipCache` 透传、SQLite `withTxIsolation` + 串行保存点、PG/MySQL `setMany`/`setRecords` 键去重与 `queryable` 事务绑定、`RedisDriver` 显式空值标记 CAS 与真实 `supportsTransactions: false` 声明。
  3. **扩展子系统状态机收口**：`Queue` 调度统一仅由 `pop()` 单次原子占位后继任务、`Worker` 停机通过 `releaseLease()` 归还待处理任务、`BlobStorage` 显式收集所有并发上传结果且先删分块后删元数据、`LockManager`/`IdempotencyManager`/`PubSubManager` 全量收口并发释放与状态转换竞态。

### KD-28. Milestone 9 生产级开发者体验、实用功能完备性与稳健升级 (`TASK-064` ~ `TASK-067`)
- **背景与理由**：
  在全仓安全和正确性收口后，作为 Node.js 生产级 SDK，核心痛点转向开发者体验与高频原语缺失：连接需要显式重复声明 `driver`+`url`、缺少 `Symbol.asyncDispose` 自动化资源释放、Schema 定义与泛型重复书写、`Table` 缺少 `findOne`/`getOrSet`(Singleflight)/`setIfAbsent`/`patch`/`paginate`/`updateWhere`/`deleteWhere`/`scan`/`updateMany` 与 `getBlobStream` 入口、以及缺少 `capabilities()`/`stats()`/`onSlowQuery` 与结构化 `isKvdbError` 诊断支持。
- **决策内容**：
  1. **向后兼容的现代入口与生命周期**：`KVDB.open(urlOrOptions, overrides?)` 与可选 `driver` 自动识别 URL scheme，同时完整保留 `new KVDB({ driver, ... })`；为 `KVDB`、`LockHandle`、`Subscription` 实现 `[Symbol.asyncDispose]()` 适配 `await using` 语法；提供 `poolConfig` 通用连接池选项向四大远程驱动映射并保留 `pool` 透传通道。
  2. **单一事实来源 Schema 与高性价比 Table 原语**：通过 `defineSchema()` + `db.schemaTable()` 实现列类型自动推断；`getOrSet()` 内置进程内 Singleflight 避免热点并发击穿；`scan()` / `keys()` / `updateWhere()` / `deleteWhere()` 统一支持基础 KV 表与物理 Schema 表；`paginate()` 返回完整分页元数据。
  3. **向后兼容的错误细分与慢查询监控**：保留 `KvdbErrorCode` 原有 5 个枚举值不破坏既有断言，新增细粒度可选 `detailCode`、类型守卫 `isKvdbError()`、`KvdbNotFoundError`/`KvdbConflictError`/`KvdbTimeoutError`、`db.capabilities()`/`db.stats()` 与脱敏慢操作回调 `onSlowQuery`。

### KD-29. Multi-Key 搜索键按需预编译自动提取与无主键 `insert` (`TASK-068` ~ `TASK-070`)
- **背景与理由**：
  用户仅将有查询/排序需求的少数业务字段声明为 Schema `keys` 物理列以获得 B-Tree 原生索引性能，但在 `set`/`setMany`/`patch`/`update` 时必须手写将字段再搬运一次到 `options.keys`，容易遗漏且在更新 `value` 时导致物理列与 JSON 不一致。
- **决策内容**：
  1. **零正则 O(1) 预编译路径提取**：`KeyDefinition` 新增可选 `path?: string`；`normalizeTableSchema()` 在初始化时预拆分一次路径段数组；写入路径优先采纳显式 `options.keys`，其次自动从 `value`（含 `patch` 后的新 `value`）按路径提取已有值；若更新时 `value` 未携带某个此前独立的物理列则保留原列值（不误擦除），确保兼容所有分立存储模式。
  2. **热路径性能优先**：仅在存在物理 `schema` 且未关闭 `autoSyncKeys` 时提取声明的少数字段，普通 KV 表零开销，不额外增加数据库往返。
  3. **`table.insert(value, options?)`**：支持无主键值快速写入（复用 `value[pkName]` 或生成 UUID 并以防覆盖语义插入，冲突抛 `KvdbConflictError`）。
