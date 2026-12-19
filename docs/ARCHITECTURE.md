# ARCHITECTURE.md — KVDB SDK 系统架构总述与技术规格

> 本文件是系统架构与模块契约的统一事实来源（Source of Truth）。
> 详尽 API 与行为规格见 `docs/SPEC.md`，构建与运行指南见 `docs/BUILD.md`，架构决策记录见 `docs/AI/DECISIONS.md`。

---

## 1. 架构总览

KVDB SDK 以 **AI 友好、易用、生产可用且可靠** 为核心目标（不替代强关系 ORM 或大规模分布式中间件），采用分层与双契约设计：
- 上层对开发者暴露极简且类型安全的门面 API（`KVDB`、`Table`、`Cache`、`WriteBatcher`、TC39 装饰器）；
- 下层将纯键值能力（`KVStore`）与高级查询/物理多键能力（`Driver`、`SchemaTableDriver`）严格隔离；
- 通过统一 AST 实现类 Mongo 风格查询到多数据库原生表达式的精准下降。

```text
┌─────────────────────────────────────────────────────────────────────────────┐
│                            Public Facade API                                │
│   KVDB  │  Table<Value, Keys>  │  Cache  │  @Cacheable  │  WriteBatcher     │
└──────────────┬───────────────────────────────────────────────┬──────────────┘
               │                                               │
┌──────────────▼──────────────┐                 ┌──────────────▼──────────────┐
│        Rich Driver Layer    │                 │     Minimum KVStore Layer   │
│   (Query, Multi-Key Schema, │                 │ (Get/Set/Del/TTL/Iterator,  │
│    DDL, Secondary Indexing, │                 │  Multi-tier Cache Stores)   │
│    Auto-Batch, Atomic Update)                 │                             │
└──────────────┬──────────────┘                 └──────────────┬──────────────┘
               │                                               │
┌──────────────▼───────────────────────────────────────────────▼──────────────┐
│                            Database Drivers                                 │
│  node:sqlite (SQLite)   │ pg (PostgreSQL) │ mongodb │ ioredis (Redis) │ mysql2 (MySQL)     │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. 模块结构与认知边界 (Cognitive Directory Map)

模块严格遵循**认知驱动拆分**（AI 能否孤立理解），各层职责与输入输出高度内聚：

```text
src/
├── index.ts                 # 唯一公开入口：导出 KVDB / Table / Cache / 装饰器 / Batcher / 公开类型
│
├── core/                    # 核心门面与业务逻辑（无具体数据库原生驱动调用）
│   ├── kvdb.ts              # KVDB 主实例：管理驱动生命周期、Table 单例缓存、TTL 清理
│   ├── kvdb-factory.ts      # URL scheme 自动检测、连接池参数映射与驱动工厂创建
│   ├── table.ts             # Table 薄门面：聚合读/写/删/批处理/DX 宿主并暴露公开 API
│   ├── table-read.ts        # Table 读路径：点查、批量读、查询、流式游标、count 与 explain
│   ├── table-write.ts       # Table 写路径：set/setMany/update/updateRecord/insert/getOrSet
│   ├── table-delete.ts      # Table 删路径：delete/deleteMany/restore/clear/deleteByPrefix
│   ├── table-batch.ts       # Table 微批刷盘协调与 RYW 内存直通助手
│   ├── table-cache.ts       # Table 查询缓存 Epoch、写围栏与分层缓存同步协调器
│   ├── table-dx.ts          # 高频 DX 原语：paginate/scan/keys/updateMany/updateWhere/deleteWhere/increment
│   ├── table-query.ts       # Table 查询准备、软删除投影与 explain 诊断助手
│   ├── table-mutations.ts   # Table 补丁合并、深拷贝、TTL 换算与键校验助手
│   ├── table-schema.ts      # defineSchema、物理列/多键定义、path 预编译提取与动态演进校验
│   ├── batcher.ts           # WriteBatcher 微批聚合引擎：同 Key 折叠、操作保序、主键排序防死锁
│   ├── key.ts               # 前缀、命名空间与用户 key 的组合与解析
│   ├── serializer.ts        # Canonical JSON 与 fast-path 序列化/安全反序列化（防原型污染）
│   ├── soft-delete.ts       # 逻辑软删除标记、包装与无损恢复助手
│   ├── errors.ts            # 分级、可判别的错误类型体系（KvdbError / detailCode / isKvdbError）
│   ├── expiry.ts            # TTL 计算与相对/绝对时间换算助手
│   └── auto-index.ts        # 查询模式分析器与自动索引建议引擎（容量上限与防抖保护）
│
├── drivers/                 # 底层驱动适配层
│   ├── types.ts             # Driver, DriverCapabilities, SchemaTableDriver 核心契约
│   ├── shared/              # 跨 SQL 驱动共享：schema-helpers、sql-cursor、sql-driver-utils（Savepoint / purgeExpired）
│   ├── sqlite/              # SQLite 实现（sqlite-driver.ts + sqlite-schema-table.ts + sqlite-utils + dialect）
│   ├── postgres/            # PostgreSQL 实现（postgres-driver.ts + postgres-schema-table.ts + dialect）
│   ├── mongodb/             # MongoDB 实现（mongodb-driver.ts + mongo-schema-table.ts + compiler）
│   ├── redis/               # Redis 实现（基于 ioredis，Lua CAS、原生 PubSub 与 SCAN 游标）
│   └── mysql/               # MySQL 实现（mysql-driver.ts + mysql-schema-table.ts + dialect）
│
├── query/                   # 统一查询编译器与求值引擎
│   ├── ast.ts               # 跨后端统一抽象语法树节点定义（QueryNode）
│   ├── parser.ts            # 类 Mongo 过滤语法到 AST 的解析器（白名单转义与原型链防御）
│   ├── compiler.ts          # AST 到底层原生查询的下降编译器与 escapeSqlLike
│   ├── evaluator.ts         # QueryNode AST 纯内存全功能通用求值与排序引擎
│   ├── projection.ts        # select 点分字段投影解析与 JSON 重建下推助手
│   └── paths.ts             # JSON 路径与列名引用提取助手
│
├── cache/                   # 独立 Cache 子系统
│   ├── cache.ts             # Cache 门面：分层存储查找、SWR wrap()、并发未命中合并
│   ├── types.ts             # KVStore 最小公约契约
│   └── stores/              # 各层 Store 实现（MemoryStore, SqliteStore, RedisStore）
│
├── decorators/              # TC39 标准装饰器（TypeScript 5.x 原生）
│   ├── cacheable.ts         # @Cacheable / @CacheClear 装饰器工厂
│   └── cache-key.ts         # 稳定参数哈希与 Cache Key 构造逻辑
│
├── plugins/                 # 插件与生命周期钩子系统
│   ├── types.ts             # Hook 签名与插件上下文定义
│   └── runtime.ts           # 读写查生命周期的洋葱模型运行时（零开销快速路径）
│
├── queue/                   # 可靠任务队列子系统 (Queue / Worker / Lease / Backoff)
│   ├── queue.ts             # Queue 核心门面：入队、批量入队、原子租约拉取、ack/nack/heartbeat
│   ├── queue-schedule.ts    # Cron 与固定间隔定时调度治理
│   ├── queue-admin.ts       # 队列观测与维护：getJob/getStats/retryFailed/clean
│   ├── worker.ts            # 全托管 Worker 轮询与并发执行器（心跳续期与优雅停机）
│   └── types.ts             # 队列状态机与配置类型
│
├── lock/                    # 分布式互斥锁 (LockManager / Heartbeat / Token Guard)
│   ├── lock.ts              # 锁管理器与 LockHandle（autoHeartbeat 自动续期）
│   └── types.ts             # 锁参数与状态接口
│
├── limiter/                 # 滑动窗口加权限流器 (RateLimiter)
│   ├── rate-limiter.ts      # 双窗口滑动加权算法与 O(1) 内存限流实现
│   └── types.ts             # 限流配置与结果
│
├── idempotency/             # 接口与任务幂等守护器 (IdempotencyManager)
│   ├── idempotent.ts        # 并发竞争折叠与三态状态机守护
│   └── types.ts             # 幂等参数与记录接口
│
├── schedule/                # 分布式 Cron 定时任务调度器
│   ├── cron-parser.ts       # 标准 5 段 Cron 表达式解析器与下次运行时间计算
│   └── types.ts             # 调度配置与类型
│
├── adapters/                # Keyv / Unstorage 社区生态标准适配器
│   └── keyv.ts              # 符合 Keyv Storage Adapter 规范的桥接适配器
│
├── pubsub/                  # 跨实例与进程内事件总线及 Key 监听
│   ├── pubsub.ts            # PubSubManager（进程内快速分发 + 多实例持久表安全轮询）
│   └── types.ts             # 事件消息与订阅接口
│
├── blob/                    # 大对象分块流式存取 (BlobStorage / 256KB Chunks)
│   ├── blob.ts              # 自动分块切片存储、Manifest 维护与顺序重组
│   └── types.ts             # Blob 元数据与切片配置
│
├── metrics/                 # 运行时链路指标探针与 APM 钩子 (MetricsCollector)
│   ├── metrics.ts           # 读写吞吐、缓存命中率与滑动窗口延迟分位数统计
│   └── types.ts             # 指标数据结构与事件钩子定义
│
└── types/                   # 全局通用类型定义（JsonValue, MaybePromise 等）
```

### 核心模块职责表

| 模块 | 职责 (一件事) | 输入 | 输出 | 关键依赖 |
|---|---|---|---|---|
| `core/kvdb.ts` | 数据库实例生命周期、Table 单例缓存复用、全局资源优雅停机 | `KVDBOptions` | `KVDB` 实例 | `core/kvdb-factory`, `cache/cache`, `core/table` |
| `core/kvdb-factory.ts` | URL scheme 严格检测、连接池参数映射与驱动工厂创建 | `KVDBOptions` | `DriverFactory` | `drivers/*` |
| `core/table.ts` | Table 薄门面：组装读写删/批处理/DX 宿主并暴露公开 API | key, value, query | CRUD 操作结果 | `core/table-read`, `core/table-write`, `core/table-delete`, `core/table-dx` |
| `core/table-read.ts` | 读路径：点查、批量读、查询、游标、`count`（软删 AST 下推）、`explain` | key, `FindQuery` | 值/记录/诊断 | `drivers/types`, `query/*`, `core/table-query` |
| `core/table-write.ts` | 写路径：`set`/`setMany`/`update`/`updateRecord`/`insert`/`getOrSet` | key, value, opts | 写入/更新结果 | `core/table-schema`, `core/table-batch`, `core/batcher` |
| `core/table-delete.ts` | 删路径：`delete`/`deleteMany`/`restore`/`clear`/`deleteByPrefix` | key, opts | 删除数/布尔值 | `core/soft-delete`, `core/table-cache` |
| `core/table-cache.ts` | 查询缓存 Epoch、写围栏与分层缓存同步协调器 | cKey, value | 缓存命中/失效 | `cache/cache`, `core/table-query` |
| `core/table-dx.ts` | 高频 DX 原语：`paginate`/`scan`/`keys`/`updateMany`/`updateWhere`/`deleteWhere`/`increment` | query, mutator | 分页/游标/计数 | `core/table-query`, `query/parser` |
| `core/batcher.ts` | 内存微批合并、同 Key 覆盖写/写删抵消、主键升序排序防死锁 | 写入/删除请求 | 聚合后统一批次 | `core/table-schema` |
| `core/table-schema.ts` | `defineSchema`、动态多键契约、点分 `path` 预编译提取与演进校验 | `MultiKeySchema` | 校验后元数据 | `core/errors` |
| `core/serializer.ts` | 值 ↔ Canonical / fast-path JSON 与安全反序列化（防原型污染） | 任意 JSON 值 | 规范字符串 / 对象 | 无 |
| `drivers/types.ts` | 定义 Driver / SchemaTableDriver / Capabilities 契约 | — | 接口与类型声明 | `cache/types`, `query/ast` |
| `drivers/shared/*` | 跨 SQL 驱动共享：`sql-cursor`、`sql-driver-utils`（Savepoint / `purgeExpired`）、`schema-helpers` | 方言参数, AST | 流式行/清理计数 | `query/compiler` |
| `query/parser.ts` | 声明式 Mongo 查询对象 → 后端无关的 AST（深度/宽度/总节点预算） | 查询文档 | `QueryNode` AST | `query/ast` |
| `cache/cache.ts` | 多层缓存透明穿透、SWR 异步续期、并发防击穿与活跃写/全局围栏 | `CacheOptions` | `Cache` 门面实例 | `cache/types`, `cache/stores/*` |
| `decorators/cacheable.ts` | 声明式方法级缓存（TC39 标准，隔离类/私有方法/`Symbol.for`） | 缓存配置 | 包装后方法 | `cache/cache`, `decorators/cache-key` |
| `plugins/runtime.ts` | 拦截读写查生命周期钩子（洋葱模型） | Hook 定义 | 拦截执行管线 | `plugins/types` |
| `queue/queue.ts` | 可靠任务队列核心：入队、原子租约拉取、ack/nack/heartbeat | payload, options | Job 实例 | `core/table` |
| `queue/queue-schedule.ts` | Cron 与固定间隔定时调度治理（`scheduleToken` 防复活） | cron/interval | ScheduledJob | `schedule/cron-parser` |
| `queue/queue-admin.ts` | 队列观测与维护：`getJob`/`getStats`/`retryFailed`/`clean` | options | 统计/计数 | `core/table` |
| `lock/lock.ts` | 跨实例分布式互斥锁与 Auto-Heartbeat 自动续期 | lock key, options | LockHandle / 执行结果 | `core/table` |
| `limiter/rate-limiter.ts` | 99.9% 精度双窗口滑动加权估计算法限流 | key, tokens | RateLimitResult | `core/table` |
| `idempotency/idempotent.ts` | 任务与接口幂等性三态状态机守护与结果直出 | key, fn, options | 业务返回值 | `core/table` |
| `schedule/cron-parser.ts` | 零外部依赖 5 段标准 Cron 表达式解析与触发推算 | cron 表达式, now | 下次执行 Date | 无 |
| `adapters/keyv.ts` | 暴露完全兼容 Keyv Storage Adapter 标准的桥接门面 | Table 实例 | KeyvStoreAdapter | `core/table` |
| `pubsub/pubsub.ts` | 进程内 EventEmitter 分发与跨实例持久事件表轮询广播 | channel, payload | 投递状态 / Subscription | `core/table` |
| `blob/blob.ts` | 超大 Buffer / 文档的 256KB 自动切片、Manifest 管理与重组 | key, buffer | BlobMeta / 完整 Buffer | `core/table` |
| `metrics/metrics.ts` | 读写吞吐、缓存命中率统计与滑动窗口响应延迟分位数采样 | 操作计时 | DatabaseMetrics 快照 | 无 |

---

## 3. 核心契约与接口

### 3.1 `KVStore` (最低层契约，`src/cache/types.ts`)
```ts
export interface KVStore {
  get(key: string): MaybePromise<RawEntry | undefined>;
  set(key: string, value: RawEntry, ttlMs?: number): MaybePromise<void>;
  delete(key: string): MaybePromise<boolean>;
  has(key: string): MaybePromise<boolean>;
  clear(): MaybePromise<void>;
  getMany?(keys: string[]): MaybePromise<(RawEntry | undefined)[]>;
  setMany?(entries: KVEntry[]): MaybePromise<void>;
  deleteMany?(keys: string[]): MaybePromise<number>;
  iterator?(prefix?: string): AsyncIterable<[string, RawEntry]>;
}
```

### 3.2 `Driver` (富层持久化驱动契约，`src/drivers/types.ts`)
```ts
export interface Driver extends KVStore {
  readonly provider: "sqlite" | "postgres" | "mongodb" | "redis" | "mysql";
  readonly capabilities: DriverCapabilities;

  getByPrefix(prefix: string): MaybePromise<KVEntry[]>;
  deleteByPrefix(prefix: string): MaybePromise<number>;
  find(where: QueryNode, options?: FindOptions, keyPrefix?: string): MaybePromise<KVEntry[]>;
  ensureIndex(jsonPath: string): MaybePromise<void>;
  update?(key: string, mutate: UpdateMutator): MaybePromise<void>;
  purgeExpired(): MaybePromise<number>;
  openSchemaTable?<Columns extends Record<string, unknown>>(
    name: string,
    schema?: TableSchema<Columns> | MultiKeySchema<Columns>,
  ): MaybePromise<SchemaTableDriver<JsonValue, Columns> | undefined>;
  raw(): unknown;
  close(): Promise<void>;
}
```

### 3.3 `SchemaTableDriver` (物理多键表内部驱动契约，`src/drivers/types.ts`)
> 注：对外 `Table` / `PhysicalRecord` / `MultiKeySchema` 公开 API 在 **v1.0.0** 中已统一为唯一字段名 `keys`；底层内部 `SchemaTableDriver` 接口使用 `columns` 表达物理表列映射。
```ts
export interface SchemaTableDriver<Value = JsonValue, Columns extends Record<string, unknown> = Record<string, unknown>> {
  schema: TableSchema<Columns>;
  setRecord(key: string | number, value: string, columns: Record<string, unknown>, ttlMs?: number): MaybePromise<void>;
  getRecord(key: string | number): MaybePromise<{ key: string | number; value: string; columns: Record<string, unknown>; expiresAt?: number } | undefined>;
  getRecordByKey?(keyName: string, keyValue: unknown): MaybePromise<{ key: string | number; value: string; columns: Record<string, unknown>; expiresAt?: number } | undefined>;
  updateRecord?(
    key: string | number,
    mutate: (current: { key: string | number; value: string; columns: Record<string, unknown>; expiresAt?: number } | undefined) => UpdateResult,
  ): MaybePromise<void>;
  delete(key: string | number): MaybePromise<boolean>;
  clear(): MaybePromise<void>;
  find(where: QueryNode, options?: FindOptions): MaybePromise<Array<{ key: string | number; value: string; columns: Record<string, unknown> }>>;
  setRecords?(items: Array<{ key: string | number; value: string; columns: Record<string, unknown>; ttlMs?: number }>): MaybePromise<void>;
  deleteRecords?(keys: (string | number)[]): MaybePromise<number>;
  addKey?(name: string, definition: KeyDefinition): MaybePromise<void>;
  addIndex?(definition: TableIndexDefinition | MultiKeyIndexDefinition): MaybePromise<void>;
}
```

---

## 4. 关键数据流 (Data Flows)

### 4.1 普通 KV 写入与读取
1. **写入 (`set`)**：
   - 触发插件 `beforeWrite` 钩子。
   - `core/serializer.ts` 将值规范化为 Canonical Text JSON。
   - `core/key.ts` 组装物理 key（`<tablePrefix><namespace>:<userKey>`）。
   - Auto Batch 缓冲或直接写入驱动；若配置了关联 Cache，同步失效/更新缓存。
   - 触发 `afterWrite` 钩子。
2. **读取 (`get`)**：
   - Auto Batch 内存直通检查（In-Memory Fast-Path，0-RTT 命中最新写入）。
   - 优先查关联 Cache（如有），命中则直接返回。
   - 穿透查底座 Driver，若过期则返回 `undefined` 并异步清理；有效则反序列化并回填 Cache。

### 4.2 动态多键（Multi-Key）物理表数据流
1. **表初始化/打开**：
   - 声明 `MultiKeySchema`（主键名/类型、二级检索键、联合索引）。
   - 驱动校验 `kvdb_schema_registry` 表：不存在则执行 DDL 创建物理表与 B-Tree 索引；已存在则严格校验一致性。
2. **多键写入与点查 (`set` / `getBy`)**：
   - 物理检索列作为首选数据库列直接持久化；业务复杂对象作为 `value` JSON 载荷存储。
   - `getBy(keyName, val)` 直接命中物理 B-Tree 索引，复杂度为 $O(1) \sim O(\log N)$，完全避免深层 JSON 扫描。
3. **动态加键 (`addKey`)**：
   - 运行时调用 `table.addKey("status", { type: "string", index: true })`。
   - 驱动执行安全的 DDL 演进（如 `ALTER TABLE ADD COLUMN`）并幂等建立索引，无缝兼容存量记录。

### 4.3 统一 JSON 查询编译流
```text
Table.find({ where: { status: "active", "profile.age": { $gt: 18 } } })
  → query/parser:   白名单校验、操作符语法检查 → 生成统一 QueryNode AST
  → (可选) cache:    以 AST 稳定哈希为 key 查 Query Cache
  → query/compiler: AST + 目标数据库 Visitor → 原生表达式
        ├─ SQLite:      "status" = ? AND json_extract("value", '$.profile.age') > ?
        ├─ PostgreSQL:  "status" = $1 AND ((value->>'profile')::jsonb->>'age')::numeric > $2
        └─ MongoDB:     { status: "active", "profile.age": { $gt: 18 } }
  → Driver 执行 → 行/文档流
  → core/serializer: 反序列化并组装返回
```

### 4.4 Auto Batch 微批合并与写聚合流水线
```text
高频并发调用 table.set() / table.delete()
  │
  ├─ 内存折叠 (coalesce: true)
  │    ├─ 同 Key 覆盖写与写删抵消
  │    └─ Multi-Key 增量浅合并 ({ ...oldKeys, ...newKeys })
  │
  ├─ 读己之写保障 (RYW)
  │    ├─ table.get(k): 内存直通读取 pending 与 inFlightSnapshot (0-RTT)
  │    └─ table.find(): 触发并发 Flush 屏障确保数据落盘后查询
  │
  └─ 触发落盘 (达到 maxBatchSize 或 maxWaitMs 超时)
       ├─ 主键严格确定性排序 (消除 Postgres/SQLite 交叉行锁死锁)
       ├─ 批量执行 (SQLite 事务批插入 / PG UNNEST 聚合 / Mongo bulkWrite)
       └─ Sequence/Generation 屏障唤醒所有等待者并透传异常
```

---

## 5. 并发、事务与死锁防护模型

1. **SQLite 驱动**：
   - 开启 `WAL` 模式（Write-Ahead Logging），读写互不阻塞。
   - 写入与更新采用 `BEGIN IMMEDIATE` 事务，防止从延迟读取升级到写入事务时发生 `SQLITE_BUSY` 冲突。
   - 热点 CRUD 与二级键点查采用 Prepared Statement 预编译语句缓存，DDL 扩展时安全失效。
2. **PostgreSQL 驱动**：
   - **单调升序排序防死锁**：在将多行批次下发给数据库（`setRecords` / `setMany`）前，对待写主键进行严格确定性升序排序，使所有并发事务获取行锁的顺序永远单调一致，数学上彻底根除 `deadlock detected`。
   - **Keyset 游标分块**：`iterator` 采用基于主键索引的 Keyset 分页，杜绝一次性加载整表导致的 Node.js 内存爆炸。
3. **MongoDB 驱动**：
   - 读写改原子更新基于 CAS / 版本比较机制，批量写入采用 `bulkWrite(ordered: false)` 充分压榨连接利用率。

---

## 6. 缓存架构与分层策略

Cache 子系统（`src/cache/`）完全独立于 KVDB，采用分层 Stores 架构：

```text
       ┌────────────────────────────────────────────────────────┐
       │                 Cache.get(key) / wrap(key)             │
       └───────────────────────────┬────────────────────────────┘
                                   │
                                   ▼
┌───────────────────┐    Miss    ┌───────────────────┐    Miss    ┌───────────────────┐
│ L1: MemoryStore   ├───────────►│ L2: SqliteMemory  ├───────────►│ L3: SqliteFile    │
│ (lru-cache v11)   │            │ (:memory:)        │            │ (data.cache.db)   │
└─────────┬─────────┘            └─────────┬─────────┘            └─────────┬─────────┘
          │ Hit                            │ Hit                            │ Hit
          └─────────────────┬──────────────┴────────────────────────────────┘
                            ▼
           反序列化返回，并自动向更高层 Store 回填数据
```

- **并发未命中合并 (In-Flight Miss Collapsing)**：对同一未命中 Key 的并发请求复用同一个在途 Promise，彻底消除缓存击穿与惊群效应（Thundering Herd）。
- **Stale-While-Revalidate (SWR)**：通过 `wrap(key, fn, { ttlMs, refreshThreshold })` 在命中过期边缘数据时先返回旧值，后台异步重新计算并刷新缓存。

---

## 7. 错误处理体系

所有系统抛出错误均派生自 `KvdbError`，提供类型安全的分级判别：

```text
KvdbError
├── KvdbConnectionError      # 数据库连接断开、连接超时或凭证失效
├── KvdbTimeoutError         # 操作超出用户指定的 timeoutMs
├── KvdbKeyError             # 非法 Key 命名（如包含未转义冒号或非法字符）
├── KvdbQueryError           # 查询操作符语法错误、未受支持的操作符
├── KvdbSchemaError          # 列类型不匹配、缺少非空字段默认值、非法多键定义
├── KvdbConfigError          # Schema 冲突、表降级违规、配置互斥
├── KvdbUnsupportedError     # 底层后端不支持某操作（capabilities 不满足）
├── KvdbTransactionError     # 事务冲突、序列化回滚失败
└── KvdbQueueError           # 队列操作错误（锁租约丢失、超限死信等）
```

---

## 8. 架构决策索引 (Architecture Decisions)

所有系统架构宪法与设计决策详见 `docs/AI/DECISIONS.md`，核心包含：
- **基础决策**: KD-1 (双层契约分离), KD-2 (AST 下降), KD-3 (Canonical JSON), KD-4 (分层 Cache), KD-5 (TC39 装饰器), KD-6 (连接池透传与能力标志), KD-7 (`undefined` 语义), KD-8 (真实 DB 合规套件)。
- **物理 Schema 决策**: KD-P1 ~ KD-P7 (物理表隔离、自动恢复、跨后端类型映射、多键与原生索引优先、动态 DDL 演进)。
- **安全与性能加固**: KD-SEC1 ~ KD-SEC2 (ANSI 转义、原型链安全), KD-PERF1 ~ KD-PERF3 (语句预编译缓存、批量契约、GC 优化)。
- **微批与写聚合**: KD-BATCH1 ~ KD-BATCH5 (正交双层配置、确定性主键排序防死锁、RYW 内存直通、保序流水线与屏障锁、Table 单例治理)。

---

## 9. 可扩展性与平滑升级指南

- **添加新后端驱动**: 仅需实现 `Driver` 契约并提供对应的 `AST Visitor`，通过跨驱动合规测试套件（`test/compliance/`）即可无缝接入，核心 Core 零改动。
- **自定义 Cache 存储**: 仅需实现 `KVStore` 契约即可插入分层缓存的任意优先级位置。
- **行为扩展**: 通过洋葱模型 Plugin 注册生命周期钩子（`beforeWrite`, `afterRead` 等），在零改动核心的前提下扩展可观测性、审计日志与加密解密。
