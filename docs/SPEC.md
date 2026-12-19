# SPEC.md — KVDB SDK 系统规格(Step 2 产出)

> 本文件定义**对外契约与行为规格**:API 形态、数据模型、语义、边界条件。
> 它是实现(Step 4)的验收标准,也是合规测试套件的依据。
> **定位说明**: `kvdb-sdk` 聚焦 **AI 友好、易用、零外部基础设施起步、生产可用且可靠**，不替代强关系 ORM（Drizzle/Prisma/Kysely）、大规模分布式任务队列（BullMQ/Temporal）或专业 Redis 集群。
> 注意:以下代码块是**规格示意**,不是实现。

---

## 1. 数据模型

- **Key**:`string`。
- **Value**:任意可 JSON 序列化的值(对象 / 数组 / 标量)。规范存储形态为 **canonical text JSON**。
- **Entry**:`{ key, value, expiresAt?, createdAt?, updatedAt? }`。
- **TTL**:毫秒。`set` 时可指定;到期后 `get` 返回 `undefined`、`exists` 返回 `false`。
- **约定**:`set(key, undefined)` 显式抛出 `KvdbSerializationError`;请使用 `delete(key)` 删除。

---

## 2. 实例创建

### 2.1 KVDB 实例
```ts
const db = new KVDB({
  driver: "postgresql",        // "sqlite" | "mongodb" | "postgresql" | "redis" | "mysql"
  url: "postgres://...",       // 连接串(sqlite 用 file 路径)
  tablePrefix: "app_",         // 物理 key/表前缀,默认空
  cache: { driver: "sqlite-memory" }, // 可选,集成缓存
});
```
- 支持多实例并存(`db1` / `db2` 互不影响)。
- 连接为**延迟建立**(首次操作或显式 `db.connect()` 时)。
- `db.close()` 释放连接与资源。
- `await db.transaction(async () => { ... })` 基于 `AsyncLocalStorage` 提供隐式透传的显式事务支持（SQLite 串行化 + `SAVEPOINT` 嵌套，PostgreSQL / MySQL / MongoDB 原生会话事务，Redis 显式抛出 `KvdbUnsupportedError`）；进入事务前自动排空活跃 `WriteBatcher`，提交后才延迟执行跨写缓存失效。

### 2.2 Table / Namespace
```ts
const users = db.table("users");
const cache = db.table("cache");
```
- 业务隔离;可各自配置独立缓存策略:`db.table("users", { cache: {...} })`。
- 物理 key = `tablePrefix + namespace + ":" + key`(具体分隔策略见实现,集中在 `core/key.ts`)。

---

## 3. 基础操作

| 方法 | 签名 | 语义 |
|---|---|---|
| `set` | `set(key, value, opts?: { ttlMs?})` → `Promise<void>` | 写入/覆盖;`undefined` 抛出 `KvdbSerializationError` |
| `get` | `get<V>(key)` → `Promise<V \| undefined>` | 未命中/过期返回 `undefined` |
| `delete` | `delete(key)` → `Promise<boolean>` | 是否删除了已存在的 key |
| `exists` | `exists(key)` → `Promise<boolean>` | 考虑 TTL |
| `clear` | `clear()` → `Promise<void>` | 清空当前 namespace |

---

## 4. 批量操作

| 方法 | 签名 | 语义 |
|---|---|---|
| `getMany` | `getMany<V>(keys[])` → `Promise<(V \| undefined)[]>` | 顺序对应输入 |
| `setMany` | `setMany(entries: {key,value,ttlMs?}[])` → `Promise<void>` | 原生批量优先,回退循环 |
| `deleteMany` | `deleteMany(keys[])` → `Promise<number>` | 返回删除数 |

---

## 5. Prefix 操作

| 方法 | 签名 | 语义 |
|---|---|---|
| `getByPrefix` | `getByPrefix<V>(prefix)` → `Promise<{key,value}[]>` | 命名空间内前缀扫描 |
| `deleteByPrefix` | `deleteByPrefix(prefix)` → `Promise<number>` | 返回删除数 |

> 后端通过 `capabilities.supportsPrefixScan` 声明能力;不支持的后端由核心用 `iterator` 回退。

---

## 6. JSON 查询

### 6.1 查询文档(Mongo 风格)
```ts
const adults = await users.find({
  where: {
    "profile.age": { $gt: 18 },        // 嵌套路径 + 比较
    status: "active",                  // 等值
    $or: [{ vip: true }, { credits: { $gte: 100 } }],
  },
  limit: 50,
  sort: [{ path: "profile.age", direction: "desc", type: "number" }],
});
```

### 6.2 支持的操作符(v1+)
- 比较:`$eq` `$ne` `$gt` `$gte` `$lt` `$lte` `$in` `$nin`
- 字符串:`$startsWith` `$contains` `$like`（仅接受字符串操作数；`$startsWith`/`$contains` 在 SQL 使用 `ESCAPE '|'` 转义通配符，`$like` 限制长度 <= 1024 与 `%` 段数 <= 12；Mongo 使用转义静态正则并限制复杂度避免 ReDoS）
- 存在:`$exists`
- 逻辑:`$and` `$or` `$nor` `$not`
- 数组:`$elemMatch` `$all` `$size`（支持 SQLite/PG/MySQL/MongoDB/Redis 全引擎一致语义，校验整数与元素类型）
- 投影与游标控制:`select: string[]`（支持点分路径，下推至 MongoDB `doc.*` 与 SQLite/PG/MySQL 原生 JSON 投影片段减少传输体积）、`yieldEvery?: number`（SQLite 流式游标事件循环让渡）
- 查询诊断:`await table.explain(query)` 输出驱动、Query Cache 可命中性、待刷微批、物理列路由、Keyset 游标命中状态与编译目标 SQL/Filter

### 6.3 跨后端语义保证(必须在合规测试中验证)
- **缺失 vs NULL**:`$exists:false` 与 `$ne` 在 SQLite/Postgres 用显式 `IS [NOT] NULL` 翻译,语义对齐 Mongo。
- **数值比较**:JSON 取出的文本在比较前强制类型转换；PostgreSQL / MySQL 排序与单列 Keyset 游标支持类型感知 JSON 排序（默认区分数值与文本，且支持 `sort[].type` 显式声明）。
- **结果形状**:所有后端返回 `{ key, value }[]`,`value` 已还原为原始 JSON 值。
- **插件钩子一致性**:`beforeWrite`/`afterWrite` 在 `set`/`setMany` 生效，`beforeRead`/`afterRead` 在 `get`/`getMany`/`find`/`findCursor`/`findRecords`/`findRecordsCursor`/`getRecord`/`getBy` 生效，`beforeQuery`/`afterQuery` 在 KV 表与 Schema 表一致触发。

---

## 7. TTL / 索引 / 过期

- **TTL**:有原生 TTL 的后端(Mongo TTL index 等)委托原生;无的(SQLite/PG)由 SDK 存 `expiresAt` 并在读取时判定 + 后台清理。
- **索引**:`table.ensureIndex("profile.age")` 在对应后端建表达式/GIN 索引;高频 path 可由插件自动建。
- **自动过期**:惰性(读时判定)+ 周期清理,二者结合。

---

## 8. Cache 系统

### 8.1 独立使用
```ts
const cache = new Cache({ driver: "sqlite-memory" });
// 或多层
const cache = new Cache({ stores: ["memory", { driver: "sqlite", file: "./cache.db" }] });

await cache.set("k", v, { ttlMs: 60_000 });
await cache.get("k");        // miss → undefined
await cache.delete("k");
await cache.clear();
```
- 后端:`memory`(lru-cache) / `sqlite-memory` / `sqlite`(file) / `redis`。
- `wrap(key, fn, { ttlMs, refreshThreshold })`: memoize + stale-while-revalidate，并内置**并发未命中合并保护（In-flight Miss Collapsing）**：对同一冷缓存 Key 的高并发请求自动合并，底层 `fn` 仅执行一次，彻底杜绝缓存击穿与惊群效应（Thundering Herd）。

### 8.2 集成进 KVDB
```ts
const db = new KVDB({ driver: "postgresql", url, cache: { driver: "sqlite-memory" } });
```
- 用途:Query Cache、热数据缓存、Read Cache、Prefix Cache。
- 失效策略:写穿(写时失效相关 key);Query Cache 以 AST 稳定哈希为 key。

---

## 9. 装饰器缓存(TC39)

```ts
class UserService {
  @Cacheable({ ttlMs: 30_000 })
  async getUser(id: string) { /* ... */ }

  @Cacheable({ store: sqliteCache, cacheKey: (args) => `user:${args[0]}` })
  async fetchData(id: string) { /* ... */ }

  @CacheClear({ cacheKey: (args) => `user:${args[0]}` })
  async updateUser(id: string, patch: object) { /* ... */ }
}
```
- **key 生成**:默认 `类名 + 方法名 + stableSerialize(args)`;可用 `cacheKey` 覆盖;参数可实现 `CacheableKey { cacheKey: string }` 逃生接口。
- **稳定序列化**:处理对象 key 排序、`undefined`、拒绝/处理循环引用。
- **约束**:装饰器缓存必须有 TTL 或有界,禁止无界 memoize。

---

## 10. 扩展点

| 扩展 | 方式 |
|---|---|
| 自定义 Driver | 实现 `DriverFactory` + `BackendVisitor`,跑通合规套件 |
| 自定义 Cache Driver | 实现 `KVStore`,塞进 `stores: [...]` |
| Hook | `beforeWrite/afterWrite/beforeRead/afterRead/beforeQuery/afterQuery` |
| 中间件 | 包裹操作管线 |
| Plugin | `Plugin.setup(context)` 内注册以上各项 |

---

## 11. 错误与边界

- 所有错误为可判别的具名类型(如 `KvdbConnectionError` / `KvdbQueryError` / `KvdbSerializationError`)。
- 未连接时操作 → 抛 `KvdbConnectionError`(或自动延迟建连,二选一,实现时定稿并记入 nextsession)。
- 不支持的操作符 → `KvdbQueryError`,信息中含后端与操作符名。
- 循环引用值 → `KvdbSerializationError`。

---

## 12. TypeScript 支持

- `KVDB`/`Table` 泛型化值形状:`db.table<User>("users")` 使 `get` 返回 `User | undefined`。
- 值形状用 phantom 类型携带,提供 `InferValue<typeof table>`。
- 查询 `where` 的 path 在 v1 为字符串(后续可上 typed path)。

---

## 13. 设计边界与非目标

- 5 大后端（SQLite 原生 `node:sqlite`、PostgreSQL、MySQL、MongoDB、Redis）已全量支持并通过 Docker 实库合规验证（当前版本 `v2.0.0`）。
- typed JSON path 的编译期校验。
- 跨 namespace / 跨实例分布式事务。
- 分布式缓存强一致性协议。

## 14. 动态多键（Multi-Key）与物理 Schema Table

KVDB 支持通过 `defineSchema(...)` + `db.schemaTable<Value>(name, schema)`（或 `db.table<Value, Keys>(name, { schema })`）定义与管理物理 Schema Table。底层在 SQLite、PostgreSQL、MySQL、MongoDB 中自动创建物理表/集合，将主键与二级键映射为物理字段并挂载原生 B-Tree 索引，兼具 KV 的灵活性与物理关系的索引查询性能。

### 14.1 Schema 契约定义（v1.0.0 唯一规范：`keys`）
```ts
interface MultiKeySchema<Keys, PKType> {
  // 物理主键定义（可选，默认 name: "key", type: "string"；支持 "integer"）
  primaryKey?: { name: string; type?: "string" | "integer" };
  // 二级键（物理列）定义
  keys: Record<string, {
    type: "string" | "integer" | "number" | "boolean" | "json";
    nullable?: boolean;
    default?: unknown;
    index?: boolean | { name?: string; unique?: boolean };
    path?: string; // 可选点分路径自动提取（如 "address.city"）
  }>;
  // 表级复合物理索引
  indexes?: Array<{
    name?: string;
    keys: string[];
    unique?: boolean;
  }>;
  // 是否自动维护 created_at / updated_at（默认 true；设 false 可建极简表或自定义时间戳列）
  timestamps?: boolean;
}
```

- **核心保留字段**：`value`、`expires_at`、`_id`、`_sort_val`、`__proto__`、`constructor`、`prototype`；`timestamps: true` 时另保留 `created_at`、`updated_at`；默认主键名为 `key`（若未自定义）。
- **v1.0.0 统一术语**：对外 API 已彻底移除历史 `columns` 别名，统一使用 `keys`（`schema.keys`、`set(k, v, { keys })`、`record.keys`、`insert().keys`、`where: { keys, value }`、`updateRecord` 回调与返回值）。无 schema 的表仍为普通 KV 表，同名普通 KV 表与 schema 表禁止冲突。

### 14.2 写入与多键点查
```ts
// 方式 1：无主键防重插入（自动从 value[primaryKey] 提取或生成 UUID；冲突抛 KvdbConflictError）
const inserted = await tokens.insert({
  address: "0x1234",
  symbol: "ETH",
  chainId: "ethereum",
});
// inserted: { key: "0x1234", value: { ... }, keys: { symbol: "ETH", chainId: "ethereum" } }

// 方式 2：显式主键写入（未传 options.keys 时自动从 value 提取同步；显式 options.keys 永远优先）
await tokens.set("0x1234", { name: "Ethereum", decimals: 18 }, {
  keys: { symbol: "ETH", chainId: "ethereum" },
  ttlMs: 3600_000,
});

// 主键读取（仅返回 Value）
const val = await tokens.get("0x1234");

// 任意物理二级键高效点查（直接走物理 B-Tree 索引，返回 PhysicalRecord | undefined）
const token = await tokens.getBy("symbol", "ETH");

// 读取完整物理记录
const record = await tokens.getRecord("0x1234");
// record: { key: "0x1234", keys: { symbol: "ETH", chainId: "ethereum" }, value: { ... } }
```

### 14.3 动态 Key 扩展与物理表自动演进（Zero-Downtime Evolution）
支持应用在运行期间零停机动态扩展键与索引：

```ts
// 1. 动态增加物理键（自动执行 ALTER TABLE ADD COLUMN / 索引创建）
await tokens.addKey("isL2", {
  type: "boolean",
  default: false,
  index: true,
});

// 2. 动态创建多列物理复合索引
await tokens.addIndex({
  keys: ["chainId", "isL2"],
  unique: false,
});
```
- **演进幂等**：重复添加同名 key 或同名/同列索引幂等安全，不抛异常。

### 14.4 原子局部更新与批量操作对齐
物理 Schema Table 具备与普通 KV Table 完全一致的 API 能力与生命周期集成：
- **原子局部更新（`Table.update`）**：在底层驱动独占锁（SQLite 立即事务 / Postgres `FOR UPDATE` / Mongo CAS 乐观锁重试循环）下原子执行读取、合并与持久化；自动保留现有 TTL，维护二级列数据，并同步更新独立点查缓存与触发 `afterWrite`。
- **批量操作（`getMany`, `setMany`, `deleteMany`）**：全面适配物理 Schema 表，自动进行多键批量校验、批量持久化与批量缓存清理。
- **缓存隔离机制**：Schema Table 的点查缓存键严格采用 `schema:${schemaName}:${key}` 命名空间，与普通表 `namespace:key` 完全物理隔离，杜绝跨表缓存污染。
- **全局过期数据清理**：`KVDB.purgeExpired()` 自动遍历 `kvdb_schema_registry` 中所有物理 Schema 表并统一清理过期数据。

### 14.5 安全防卫与演化安全规范
- **ANSI 标识符安全转义**：列名、主键名、索引名在 SQLite 和 PostgreSQL 下统一使用 ANSI 双引号转义 `"${ident}"`，全面支持 SQL 关键字列（如 `order`, `group`, `user`, `select`, `from`）作为物理列名。
- **原型链与保留字拦截**：严格阻止 `__proto__`, `prototype`, `constructor`, `_id` 以及大小写变体的系统保留字段用作键名。
- **查询路径白名单**：JSON 路径和列名字段强制进行 `/^[A-Za-z0-9_$-]+$/` 正则白名单校验，杜绝注入漏洞。
- **非空演化强制默认值**：在已有表中通过 `addKey` 增加非空列（`nullable: false`）时，强制要求指定 `default` 默认值，彻底避免因已有行导致 DDL 扩展失败与崩溃。

---

## 15. 动态多键与 Schema 查询

### 15.1 智能物理列路由
在 `table.find` 查询中，顶层 `where` 条件会自动识别已声明的物理主键与二级键。如果字段属于物理列，查询编译器自动将其编译为列级原生比较（例如 SQL 的 `symbol = ?`，Mongo 的顶层 `{ symbol: "..." }`），直接命中 B-Tree 物理索引；未声明的字段则降级为 JSON 字段路径提取。

```ts
// 直连多键查询（全量走物理索引）
const list = await tokens.find({
  where: {
    chainId: "ethereum",
    isL2: false,
  },
  sort: [{ path: "symbol", direction: "asc" }],
  limit: 20,
});
```

### 15.2 显式命名空间查询（高级混合查询）
亦支持通过 `keys` 与 `value` 进行显式分离混合过滤：
```ts
await tokens.find({
  where: {
    keys: { chainId: "ethereum" },               // 物理索引键过滤
    value: { "metrics.holders": { $gt: 1000 } }, // JSON 内部字段过滤
  },
  sort: [{ path: "symbol", direction: "asc" }],
});
```

---

## 16. 可靠任务队列系统 (Queue Subsystem)

KVDB 内置轻量级**可靠任务队列子系统 (Lightweight Reliable Queue)**。基于已有的物理 Schema Table 引擎构建，零外部消息队列中间件依赖（无需 Redis、RabbitMQ 或 BullMQ），适合中小规模异步任务与后台调度场景（不替代 BullMQ 等专业分布式队列集群）。

### 16.1 设计目标与生产级特性

1. **至少交付一次保证 (At-Least-Once Delivery)**：任务在被消费处理期间不会从存储中删除；通过租约锁定机制（Visibility Timeout）确保工作节点崩溃后任务自动复活重试。
2. **租约抢占与防重复提交 (Atomic Lease & Token Guard)**：
   - 多 Worker / 跨进程抢占任务时，基于 `Table.update` 底层并发控制（SQLite 立即独占锁 / Postgres & MySQL 重试乐观锁 / Mongo CAS 乐观锁 / Redis Lua CAS）从候选任务窗口中争抢任务并派发独占 `lockToken`（当前未实现 `FOR UPDATE SKIP LOCKED`）。
   - 任何 `ack`、`nack`、`heartbeat` 必须匹配有效的 `lockToken`，降低网络延迟导致的过期脏提交风险。
3. **退避重试与死信队列 (Exponential Backoff & Dead-Letter Queue)**：
   - 支持固定延时（`fixed`）或指数退避（`exponential`）重试策略。
   - 超过 `maxAttempts` 后自动进入 `failed` 死信状态，记录错误堆栈，支持后期告警与人工重放。
4. **幂等去重 (Deduplication)**：支持通过业务唯一的 `jobId` 对活跃任务（`waiting` / `delayed` / `active`）防重复入队。
5. **优先级调度与延时执行 (Priority & Delayed Scheduling)**：支持按优先级（**数值越小优先级越高**，如 `-10` 高于 `0`，默认 `0`）与延时（`delayMs`）精准出队。
6. **自动心跳守护 (Auto-Heartbeat)**：长耗时任务在 Worker 处理期间自动周期性续期可见性超时，租约丢失时触发 `"leaseLost"` 事件。

### 16.2 队列模型与生命周期状态机

#### 任务状态 (Job State)
- `waiting`: 就绪等待消费。
- `active`: 已被 Worker 租约锁定正在处理。
- `delayed`: 延时计划中或处于退避等待期。
- `completed`: 成功完成。
- `failed`: 超过最大重试次数，转入死信。

#### 核心类型契约
```ts
export type JobState = "waiting" | "active" | "delayed" | "completed" | "failed";

export interface BackoffOptions {
  type: "fixed" | "exponential";
  delayMs: number;
}

export interface JobOptions {
  priority?: number;            // 默认 0（数值越小越优先）
  delayMs?: number;             // 延迟毫秒（>= 0）
  maxAttempts?: number;         // 最大尝试次数，默认 3
  backoff?: BackoffOptions;     // 默认指数退避 1000ms
  jobId?: string;               // 可选业务幂等去重 ID
  removeOnComplete?: boolean;   // 完成后是否立即删除
}

export interface Job<Payload = unknown, Result = unknown> {
  readonly id: string;
  readonly state: JobState;
  readonly priority: number;
  readonly runAt: number;
  readonly attempts: number;
  readonly maxAttempts: number;
  readonly lockToken?: string;
  readonly lockExpiresAt?: number;
  readonly createdAt: number;
  readonly updatedAt: number;
  readonly payload: Payload;
  readonly result?: Result;
  readonly error?: string;
}

export interface QueueStats {
  waiting: number;
  active: number;
  delayed: number;
  completed: number;
  failed: number;
  total: number;
}
```

### 16.3 生产使用范式

#### 1. 生产者入队 (Producer)
```ts
import { KVDB } from "kvdb-sdk";

const db = new KVDB({ driver: "sqlite", url: "./app.db" });
const queue = db.queue<{ email: string; template: string }>("mail_sender");

// 立即入队
const job = await queue.push({ email: "user@example.com", template: "welcome" });

// 高优先级（-10 优先于 0）+ 延时入队 + 幂等去重
await queue.push(
  { email: "billing@example.com", template: "invoice" },
  {
    priority: -10,
    delayMs: 60_000,
    maxAttempts: 5,
    backoff: { type: "exponential", delayMs: 2000 },
    jobId: "invoice_order_1001",
  }
);

// 批量入队
await queue.pushMany([
  { payload: { email: "a@test.com", template: "news" }, options: { priority: 1 } },
  { payload: { email: "b@test.com", template: "news" }, options: { priority: 1 } },
]);
```

#### 2. 消费者工作流 (Worker Runner)
```ts
// 启动生产级全托管 Worker
const worker = db.worker(
  queue,
  async (job) => {
    // 业务逻辑，返回值自动记入 job.result
    return await sendEmail(job.payload.email, job.payload.template);
  },
  {
    concurrency: 5,           // 并发工作槽位
    pollIntervalMs: 500,      // 空闲轮询间隔
    autoHeartbeat: true,      // 自动长任务心跳续期
  }
).start();

// 优雅关闭 Worker (等待正在执行的任务处理完成)
await worker.close();
```

#### 3. 分布式手动拉取模式 (Manual Pull / ACK / NACK)
```ts
// 原子租约获取候选就绪任务
const job = await queue.pop({ visibilityTimeoutMs: 60_000 });

if (job) {
  try {
    const res = await doHeavyComputation(job.payload);
    // 显式提交确认，写入结果
    await queue.ack(job.id, job.lockToken!, res);
  } catch (err) {
    // 异常显式回退，进入退避重试或死信
    await queue.nack(job.id, job.lockToken!, err instanceof Error ? err.message : String(err));
  }
}
```

#### 4. 队列监控与治理
```ts
// 获取全状态统计指标
const stats = await queue.getStats();
console.log(stats); // { waiting: 12, active: 3, delayed: 5, completed: 800, failed: 1, total: 821 }

// 清理超过 7 天的历史已完成任务
const cleaned = await queue.clean({
  states: ["completed"],
  olderThanMs: 7 * 24 * 3600_000,
});

// 重试死信队列任务
await queue.retryFailed();
```

---

## 17. 高性能微批处理与写聚合 (Auto Batch & Coalescing)

### 17.1 配置与启动
Auto Batch 可以在全局 `KVDBOptions` 中配置，也可以在具体的 `TableOptions` 中按表独立定制：

```ts
export interface AutoBatchOptions {
  /** 达到多少条时立即刷新下发底层。默认: 50 */
  maxBatchSize?: number;
  /** 最大防抖等待时间(ms)。默认: 20 */
  maxWaitMs?: number;
  /** 内存折叠模式: true 覆盖写与写删抵消; false 严格时序微批。默认: true */
  coalesce?: boolean;
  /** SQL 聚合模式: true 生成单条 multi-row SQL; false 单事务多条 Prepared SQL。默认: true */
  sqlAggregation?: boolean;
  /** 自适应微批: 空闲首写切微任务(~0ms)，高并发自动退回防抖窗口。默认: false */
  adaptive?: boolean;
}

const table = db.table("events", {
  autoBatch: {
    maxBatchSize: 100,
    maxWaitMs: 20,
    coalesce: true,
    sqlAggregation: true,
  }
});
```

### 17.2 核心行为与语义保证
1. **Multi-Key 增量浅合并**: 同 Key 多次写入携带不同二级键时，自动进行字段增量合并（`{ ...existing.keys, ...newItem.keys }`），并阻断原型链污染。
2. **读己之写一致性 (RYW)**: `get(k)` / `find()` 在执行前检测是否有待写缓存，自动排空或内存直通，确保 100% 读到最新状态。
3. **并发更新防击穿与内存直通**: 针对同一 Key 的连续 `update`，若处于缓冲中直接在内存完成原子计算，0 次数据库网络往返；初次查询自动建立 Promise 防击穿队列。
4. **PostgreSQL 死锁杜绝**: 下发前对待写主键进行严格升序排序，使并发事务获取行锁方向单调一致，彻底杜绝交叉死锁。
5. **优雅关闭与持久化保障**: `await table.flush()` 可显式排空；`await db.close()` 自动排空所有活跃表的批处理队列。

---

## 18. 分布式锁与互斥控制 (Distributed Lock & Mutex)

为跨进程互斥、单实例任务执行、库存防超卖等场景提供零外部依赖的分布式互斥锁，支持 SQLite（含 `:memory:` 与物理文件）、PostgreSQL、MySQL、MongoDB、Redis 全量驱动。

```ts
// 作用域包装器（自动加锁、自动续期心跳、自动安全释放）
const result = await db.withLock("lock:order:1001", async (lock) => {
  // 执行受保护的业务代码
  return await processOrder(1001);
}, {
  ttlMs: 10_000,         // 锁租约时间，默认 10,000ms
  waitTimeoutMs: 5_000,   // 获取锁最大等待超时，默认 5,000ms
  retryIntervalMs: 100,   // 重试间隔，默认 100ms
  autoHeartbeat: true,    // 是否在持锁期间自动续期，默认 true
});

// 手动获取与释放
const lock = await db.acquireLock("lock:cron:sync", { ttlMs: 15_000 });
if (lock) {
  try {
    await runSync();
  } finally {
    await lock.release();
  }
}
```

---

## 19. 高频原子数值计算 (Atomic Increment & Decrement)

在 `Table` 提供不依赖全量反序列化与手动合并的极速原子数值计算：

```ts
// 标量纯数值累加/累减（若 key 不存在则从 default 开始计算）
const newViews = await table.increment("article:101", 1, { default: 0 });
const newPoints = await table.decrement("user:101", 5);

// 嵌套 JSON 字段原子计算
await table.increment("user:101", 10, { path: "metrics.likes" });
```

---

## 20. 高性能业务与 API 限流器 (RateLimiter)

基于滑动窗口近似算法（Sliding Window Counter）构建，跨全数据库一致：

```ts
const limiter = db.rateLimiter({
  windowMs: 60_000, // 1 分钟窗口
  limit: 100,       // 允许 100 次
});

const res = await limiter.consume(ip);
// res: { allowed: true, remaining: 99, resetMs: 58200, retryAfterMs: 0, current: 1, limit: 100 }
if (!res.allowed) {
  throw new KvdbRateLimitError("Too Many Requests");
}
```

---

## 21. 接口与任务幂等性守护器 (Idempotency Guard)

防止支付 Webhook、表单重复点击导致的重复扣款或重复处理：

```ts
const result = await db.idempotent(`pay:order:${orderId}`, async () => {
  return await chargePayment(orderId);
}, {
  ttlMs: 86400_000,    // 成功后缓存结果 24 小时
  timeoutMs: 10_000,   // 并发相同 key 请求等待首个请求完成的最长时间
});
```

---

## 22. 分布式 Cron 定时任务调度器 (Distributed Cron Scheduler)

基于持久化 `Queue` 扩展，标准 5 段 Cron 表达式解析，采用 **At-Least-Once + 基于 `jobId` 的尽力去重（Best-Effort Dedup）** 触发语义；使用服务端宿主本地时钟计算下一次触发时间，多节点部署建议统一 UTC 时区并保持 NTP 同步：

```ts
const queue = db.queue("reports");

// 注册分布式 Cron
await queue.schedule("daily-sync", "0 0 * * *", { type: "daily" });
await queue.schedule("fast-pulse", "*/5 * * * *", { ping: true });

// 列出与取消调度
const scheduled = await queue.listScheduled();
await queue.unschedule("daily-sync");
```

---

## 23. Keyv 标准生态适配器 (Keyv Store Adapter)

使任何数据库支持的 KVDB 表无缝兼容 Node.js 社区生态（Apollo Server, Cache-Manager, Unstorage 等）：

```ts
const store = table.asKeyv();
// 符合 Keyv Storage Adapter 标准规范 (get, set, delete, clear, has)
```

---

## 24. 软删除与数据恢复 (Soft Delete & Restore)

配置 `softDelete: true` 时，删除操作标记 `_deletedAt` 逻辑删除，而不是物理移除数据：

```ts
const users = db.table("users", { softDelete: true });

// 软删除
await users.delete("u1");

// 正常查询自动过滤已删除记录
await users.get("u1"); // undefined
await users.find();    // 不包含 u1

// 显式包含已删除记录
await users.get("u1", { includeDeleted: true }); // 返回数据
await users.find({ includeDeleted: true });

// 恢复误删数据
await users.restore("u1");

// 永久物理删除
await users.hardDelete("u1");
```

---

## 25. 变更监听与事件广播 (Pub/Sub & Table Watch)

支持跨实例、跨进程事件广播，支持对单个 Key 的实时变更监听：

```ts
const pubsub = db.pubsub();

// 订阅频道
const sub = await pubsub.subscribe("chat:room_1", (msg) => {
  console.log("Received:", msg);
});

// 发布事件
await pubsub.publish("chat:room_1", { text: "Hello world", at: Date.now() });

// 监听数据表特定 Key 变更
const watcher = table.watch("config:feature_flags", (change) => {
  console.log("Config changed:", change.type, change.value);
});

await sub.unsubscribe();
await watcher.unsubscribe();
```

---

## 26. 大对象分块存取 (Chunked Blob Storage)

突破单文档大小限制（MongoDB 16MB、MySQL max_allowed_packet、Redis/SQLite 大单键），自动按 256KB 切片并维护元数据清单：

```ts
// 写入大对象（Buffer、Uint8Array 或字符串，分块默认 bypassCache: true 避免热点缓存被冲刷）
const meta = await table.putBlob("report.pdf", pdfBuffer, {
  chunkSize: 256 * 1024,
  contentType: "application/pdf",
});

// 流式写入与读取大对象（AsyncIterable，O(1) 内存分块）
const streamMeta = await table.putBlobStream("archive.bin", readableStream, {
  chunkSize: 256 * 1024,
});
for await (const chunk of table.getBlobStream("archive.bin")) { /* Buffer */ }

// 读取完整 Buffer
const buffer = await table.getBlob("report.pdf");

// 获取元数据清单
const meta = await table.getBlobMeta("report.pdf");
// { size: 1048576, totalChunks: 4, chunkSize: 262144, contentType: "application/pdf" }

// 删除大对象（自动清除元数据与所有分块）
await table.deleteBlob("report.pdf");
```

---

## 27. 内置可观测性与链路指标 (Observability & Metrics)

原生零依赖统计读写吞吐、慢查询、P95/P99 延时分位数、缓存命中率：

```ts
const metrics = db.getMetrics();
// {
//   reads: 1250,
//   writes: 480,
//   deletes: 12,
//   cacheHits: 850,
//   cacheMisses: 400,
//   cacheHitRatio: 0.68,
//   latency: { avgMs: 1.2, p95Ms: 4.8, p99Ms: 9.1, maxMs: 18.2 },
//   locksAcquired: 35,
//   locksContended: 2,
//   uptimeSeconds: 120
// }

// 重置指标
db.resetMetrics();
```

---

## 28. Milestone 9: 生产级开发者体验与实用原语（Production DX & Ergonomics）

### 28.1 零配置连接工厂 (`KVDB.open`) 与 `Symbol.asyncDispose`
- 支持通过 URL 自动识别后端（`postgres://` / `postgresql://`、`mysql://` / `mariadb://`、`mongodb://` / `mongodb+srv://`、`redis://` / `rediss://`、`sqlite:` / `:memory:` / `.db` 文件路径）：
  ```ts
  await using db = KVDB.open(process.env.DATABASE_URL ?? ":memory:");
  ```
- 同时支持 `poolConfig: { maxConnections, connectTimeoutMs, idleTimeoutMs }` 统一连接池捷径参数（自动映射各驱动），以及 `KVDB`、`LockHandle`、`Subscription` 原生 `[Symbol.asyncDispose]()`。

### 28.2 单一事实来源强类型 Schema (`defineSchema` & `db.schemaTable`)
- 使用 `defineSchema({ primaryKey?, keys, indexes? })` 配合 `db.schemaTable<Value>(name, schema, options?)` 自动推导列类型 `Columns`，避免重复手写泛型参数与运行时结构。

### 28.3 高频业务原语 (`Table` / `KVDB` 扩展)
- `table.findOne(query)` / `table.findOneRecord(query)`：直接返回首条匹配项。
- `table.getOrSet(key, factory, options?)`：内置进程内 Singleflight 防击穿并自动回填缓存/数据库。
- `table.getOrThrow(key, errorOrMessage?)`：不存在时抛出带 `detailCode: "NOT_FOUND"` 的 `KvdbNotFoundError`。
- `table.setIfAbsent(key, value, options?)`：原子“不存在才写入”，返回 `boolean`。
- `table.patch(key, partialValue, options?)`：对象浅合并局部更新。
- `table.updateMany(updates, options?)`：批量读写更新多条记录。
- `table.updateWhere(where, mutator, options?)` / `table.deleteWhere(where, options?)`：游标流式分批安全更新或删除。
- `table.paginate(query)`：标准分页对象 `{ items, total, page, pageSize, totalPages, hasNext, hasPrev }`。
- `table.scan(prefix?, options?)` / `table.keys(prefix?)`：跨 KV 与 Schema 表的流式前缀遍历迭代器。
- `table.getBlobStream(key)`：补齐 `Table` 流式读取入口。

### 28.4 生产自省、慢查询与结构化错误守卫
- `isKvdbError(err, code?)`、`detailCode` 细粒度错误分类与 `KvdbNotFoundError` / `KvdbTimeoutError` / `KvdbConflictError`。
- `db.capabilities()` 与 `db.stats()`：运行时驱动能力、活跃表统计、待刷微批计数与指标汇总。
- `slowQueryMs` & `onSlowQuery`：慢操作诊断回调（仅暴露脱敏操作上下文与耗时）。

---

## 29. Milestone 10: Multi-Key 搜索键零样板自动同步与 `insert`

针对「按搜索需求挑出少数字段设为物理索引 Key」的高性能使用模式：
- `KeyDefinition` 新增可选 `path?: string`（默认同名映射 `keyName`，也支持 `"address.city"` 点分路径）。
- **读写自动同步**：调用 `set`、`setMany`、`setIfAbsent`、`insert`、`patch`、`update`、`updateMany`、`updateWhere` 时，未在 `options.keys` 显式指定的搜索键会自动从 `value` 中 O(1) 提取并校验写入物理列（显式 `options.keys` 永远优先，传入 `{ autoSyncKeys: false }` 可关闭）。
- **无主键写入 `table.insert(value, options?)`**：自动从 `value[primaryKey.name]` 提取主键或为字符串主键生成 `UUID`，防重防覆盖后返回 `{ key, value, keys }`。





