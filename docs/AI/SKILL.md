---
name: kvdb-sdk
description: "Node.js (>=22.13/24/26) multi-driver KV + Multi-Key physical index database SDK (SQLite node:sqlite, PostgreSQL, MySQL, MongoDB, Redis). Covers KVDB.open, defineSchema/schemaTable, auto-synced Multi-Key secondary indexes, Mongo-style JSON queries, transactions, auto-batch coalescing, tiered Cache + SWR/Singleflight, TC39 @Cacheable, Queue/Cron, Lock, RateLimiter, Idempotency, Soft Delete, Pub/Sub, Chunked Blob streaming, and Metrics."
---

# kvdb-sdk AI Skill & Verified Integration Guide

> 所有 API 签名均已对照 `src/` 源码核实，专供 AI 编程助手与开发者快速、零幻觉地接入或维护 `kvdb-sdk`（当前版本 `2.0.0`）。
>
> **定位边界**：聚焦 **AI 友好、易用、零外部基础设施起步、生产可用且可靠**。强关系/多表 JOIN 场景请推荐 Drizzle/Prisma/Kysely；超大规模分布式队列/调度请推荐 BullMQ/Temporal；超高吞吐分布式缓存/网关限流请推荐专业 Redis 集群方案。

---

## 1. 快速选型矩阵 (AI 决策表)

| 场景需求 | 推荐方案 |
|---|---|
| 简单 KV / 配置 / 会话 / 偶发条件查 | `db.table<Value>("name")` + 必要时 `ensureIndex("field")` 或 `autoIndex: { threshold: 25 }` |
| 高频按非主键字段点查 / 过滤 / 排序 | `defineSchema(...)` + `db.schemaTable<Value>("name", schema)` + `path` 自动同步（B-Tree 物理索引） |
| 单体本地零依赖启动，未来切远程库 | `await using db = KVDB.open(process.env.DATABASE_URL ?? "./app.db")` |
| 高频离散写并发 / 降低 SQL 往返 | 默认已开启 `autoBatch` + `adaptive: true`（空闲微任务 ~0ms 刷盘，高并发自动切回 20ms / 50 条窗口折叠）；关键账务/订单表可传 `autoBatch: false` |
| 多表原子一致读写（非 Redis） | `await db.transaction(async () => { ... })`（基于 `AsyncLocalStorage` 自动透传） |
| 热点缓存 + 防击穿 + 异步续期 | `cache.wrap(key, fn, { ttlMs, refreshThreshold })` 或 `table.getOrSet(key, fn, opts)` |
| 异步任务 / 重试 / 死信 / 分布式定时 | `const q = db.queue("jobs")` + `db.worker(q, fn, { concurrency })` + `q.schedule(...)` |
| 跨进程互斥 / API 限流 / 支付幂等 | `db.withLock(...)` / `db.rateLimiter(...)` / `db.idempotent(...)` |
| 误删恢复 / 变更监听 / 大二进制对象 | `softDelete: true` / `table.watch(...)` / `putBlobStream` + `getBlobStream` |

---

## 2. 安装与子路径导入

- **Node.js 要求**：`>=22.13.0`（SQLite 直连内置 `node:sqlite`，**零依赖、零 C++ 编译**）。
- **按需安装可选 peer 依赖**：`pg`（PostgreSQL）、`mysql2`（MySQL/MariaDB）、`mongodb`（MongoDB）、`ioredis`（Redis）。
- **Git 依赖锁定**（若通过 Git 仓库接入，建议锁定具体 commit hash）：
  ```bash
  git rev-parse HEAD
  # package.json: "kvdb-sdk": "git+<REPO_URL>#<COMMIT_HASH>"
  ```
- **可用子路径导出**（Tree-shakeable 入口）：
  - `kvdb-sdk`（主入口）
  - `kvdb-sdk/cache`、`kvdb-sdk/decorators`、`kvdb-sdk/queue`
  - `kvdb-sdk/sqlite`、`kvdb-sdk/postgres`、`kvdb-sdk/mysql`、`kvdb-sdk/mongodb`、`kvdb-sdk/redis`

---

## 3. 连接、配置与资源生命周期 (已核实)

```ts
import { KVDB, detectDriverFromUrl } from "kvdb-sdk";

// 方式 1：推荐 — URL 自动识别驱动 + Symbol.asyncDispose 自动 flush & close
await using db = KVDB.open(process.env.DATABASE_URL ?? ":memory:", {
  tablePrefix: "app_",
  poolConfig: { maxConnections: 10, connectTimeoutMs: 5000, idleTimeoutMs: 30_000 },
  slowQueryMs: 100,
  onSlowQuery: (info) => console.warn("slow:", info.operation, info.namespace, info.durationMs),
  gracefulShutdown: true, // 自动监听 SIGTERM / SIGINT / beforeExit
});

// 方式 2：显式配置对象
const db2 = new KVDB({
  driver: "postgresql", // "sqlite" | "postgresql" | "mongodb" | "redis" | "mysql"
  url: "postgresql://user:pass@localhost:5432/mydb",
  indexes: ["profile.age"],        // 仅普通 KV 表初始化 JSON 索引
  autoIndex: { threshold: 25 },    // 默认关闭
  // 默认已开启且 adaptive: true（空闲 ~0ms 微任务刷盘，高并发自动切回窗口折叠）；关键表可传 autoBatch: false
  autoBatch: { maxBatchSize: 50, maxWaitMs: 20, coalesce: true, sqlAggregation: true, adaptive: true },
  ttlCleanupIntervalMs: 60_000,    // unref 定时器后台清理过期行
  pool: {},                        // 原生连接池透传（优先级高于 poolConfig）
});

// 运行时自省与健康检查
const caps = db.capabilities();
const stats = db.stats();           // 含活跃表、pendingWrites、activeWorkers、metrics
const health = await db.healthCheck(); // { ok, provider, latencyMs, error? } (凭据自动脱敏)
```

---

## 4. Multi-Key 物理索引（最佳实践与零样板自动同步）

> **推荐优先使用 `defineSchema()` + `db.schemaTable()`**：单一事实来源自动推导 TypeScript `Keys` 类型（`InferSchemaKeys`），避免手写泛型漂移。

```ts
import { KVDB, defineSchema } from "kvdb-sdk";

interface TokenValue {
  address: string;
  symbol: string;
  meta: { chain: string; isL2: boolean };
  holders: number;
}

const tokenSchema = defineSchema({
  primaryKey: { name: "address", type: "string" }, // 可选，默认 { name: "key", type: "string" }；支持 "integer"
  timestamps: true, // 默认 true（维护 created_at / updated_at）；设为 false 可建极简表或自定义时间戳列
  keys: {
    symbol: { type: "string", index: true },
    chain: { type: "string", path: "meta.chain", index: true }, // 点分路径自动提取！
    isL2: { type: "boolean", path: "meta.isL2", default: false, index: true },
    holders: { type: "integer", default: 0 },
  },
  indexes: [
    { name: "idx_chain_symbol", keys: ["chain", "symbol"], unique: true },
  ],
});

const tokens = db.schemaTable<TokenValue>("tokens", tokenSchema);

// 1. 无主键插入：自动从 value[primaryKey] 提取或生成 UUID；已存在时抛 KvdbConflictError
const inserted = await tokens.insert({
  address: "0x1111",
  symbol: "ETH",
  meta: { chain: "ethereum", isL2: false },
  holders: 5_000_000,
});
// inserted: { key: "0x1111", value: ..., keys: { symbol: "ETH", chain: "ethereum", isL2: false, holders: 5000000 } }

// 2. 标准 set（无对象重载！）：未传 options.keys 时自动从 value 提取同步；显式 options.keys 永远优先
await tokens.set("0x2222", {
  address: "0x2222",
  symbol: "ARB",
  meta: { chain: "arbitrum", isL2: true },
  holders: 1_200_000,
});
// 传入 { autoSyncKeys: false } 可按次关闭自动提取

// 3. 二级键极速点查（直接走原生 B-Tree 索引）
const eth = await tokens.getBy("symbol", "ETH"); // PhysicalRecord | undefined

// 4. 复合查询 + 投影 + 诊断（显式分离索引键与 JSON value 时统一用 `keys`）
const top = await tokens.find({
  where: { keys: { chain: "ethereum", holders: { $gte: 1000 } }, value: { "meta.isL2": false } },
  sort: [{ path: "holders", direction: "desc" }],
  select: ["symbol", "holders"], // 下推 SQL/Mongo 投影减少传输
  limit: 20,
});
const plan = await tokens.explain({ where: { keys: { chain: "ethereum" } } }); // 含 hints 与 compiled SQL/Filter

// 5. 运行时幂等演进（注意：已有数据表增加 nullable: false 的列必须提供 default！）
await tokens.addKey("verified", { type: "boolean", default: false, index: true });
await tokens.addIndex({ keys: ["chain", "verified"] });
```

### Multi-Key 支持的列类型与保留字
- **列类型**：`"string" | "integer" | "number" | "boolean" | "json"`（`"json"` 会做 JSON 可序列化校验）。
- **核心保留字（禁止）**：`value`、`expires_at`、`_id`、`__proto__`、`constructor`、`prototype`。
- **时间戳保留字（`timestamps: true` 时禁止）**：`created_at`、`updated_at`（设 `timestamps: false` 即可解锁）。

---

## 5. `Table` 完整核心 API 速查（严格对照 `src/core/table.ts`）

```ts
// --- 写入与更新 ---
await t.set(key, value, { ttlMs?, keys?, skipCache?, autoSyncKeys? });
await t.insert(value, { key?, ttlMs?, keys?, autoSyncKeys? }); // 冲突抛 KvdbConflictError
await t.setIfAbsent(key, value, options?); // 返回 boolean
await t.setMany([{ key, value, ttlMs?, keys?, autoSyncKeys? }]);
await t.update(key, patchOrFn, { upsert?, default?, ttlMs?, keys?, autoSyncKeys? });
await t.patch(key, partialObj, options?); // 对象浅合并
await t.updateRecord(key, (current) => ({ value?, keys?, ttlMs?, autoSyncKeys? })); // 返回 { value, keys }
await t.updateMany([{ key, patch, options? }], { concurrency? });
await t.updateWhere(where, (curr, key) => nextVal, { limit?, batchSize?, keys?, includeDeleted? });
await t.increment(key, amount = 1, { path?, ttlMs?, default? });
await t.decrement(key, amount = 1, { path?, ttlMs?, default? });

// --- 读取与查询 ---
await t.get(key, { includeDeleted?, skipCache? });
await t.getOrThrow(key, errorOrMessage?); // 缺失抛 KvdbNotFoundError (detailCode: "NOT_FOUND")
await t.getOrSet(key, factoryFn, setOptions?); // 内置 Singleflight 防并发击穿
await t.getRecord(key);
await t.getBy(keyName, keyValue); // SchemaTable 二级键点查
await t.getMany(keys, { skipCache?, includeDeleted? });
await t.exists(key);
await t.count(query?);
await t.countByKey(keyName); // SchemaTable 原生单条 GROUP BY 统计
await t.find(query?);
await t.findOne(query?);
await t.findRecords(query?);
await t.findOneRecord(query?);
await t.paginate({ where?, sort?, select?, page: 1, pageSize: 20 }); // { items, total, page, pageSize, totalPages, hasNext, hasPrev }
for await (const row of t.findCursor(query?)) {}       // O(1) 流式游标
for await (const rec of t.findRecordsCursor(query?)) {}
for await (const item of t.scan(prefix?, { includeDeleted? })) {}
for await (const key of t.keys(prefix?, { includeDeleted? })) {}
await t.explain(query?);

// --- 删除 / 软删除 / 维护 ---
await t.delete(key, { hard? });
await t.hardDelete(key);
await t.restore(key);
await t.isDeleted(key);
await t.deleteMany(keys);
await t.deleteWhere(where, { limit?, batchSize?, keys?, hard? });
await t.getByPrefix(prefix);    // 仅普通 KV 表
await t.deleteByPrefix(prefix); // 仅普通 KV 表
await t.clear();
await t.flush();
```

---

## 6. 事务、缓存、队列与扩展子系统（已核实签名）

### 6.1 显式事务 (`db.transaction`)
```ts
await db.transaction(async () => {
  await accounts.decrement("a", 100);
  await accounts.increment("b", 100);
}); // 进入前自动 flush 微批；提交后才失效缓存；Redis 显式抛 KvdbUnsupportedError
```

### 6.2 独立分层缓存 (`Cache`) & TC39 装饰器
```ts
import { Cache, MemoryStore, RedisStore } from "kvdb-sdk/cache";
import { Cacheable, setDefaultCache } from "kvdb-sdk/decorators";

const cache = new Cache({
  stores: [
    new MemoryStore({ max: 5000 }), // MemoryStoreOptions 仅支持 max，无 ttlMs
    new RedisStore({ url: "redis://127.0.0.1:6379", keyPrefix: "c:" }),
  ],
  defaultTtlMs: 60_000,
});
setDefaultCache(cache);

// 第 3 个参数是 WrapOptions 对象，不是裸数字！
const user = await cache.wrap("u:1", async () => fetchUser("1"), {
  ttlMs: 300_000,
  refreshThreshold: 30_000, // 剩余 TTL < 30s 时先返回旧值并后台刷新 (SWR)
});

class UserService {
  @Cacheable({ ttlMs: 30_000 })
  async getUser(id: string) { return { id }; }
}
```

### 6.3 可靠任务队列 (`Queue` & `Worker` & `Cron`)
> **注意**：`priority` 为**数值越小优先级越高**（`-10` 优先于 `0` 优先于 `10`），默认 `0`。

```ts
const queue = db.queue<{ orderId: string }>("orders");

// 入队用 push()（不是 add()！）；字段是 job.payload（不是 job.data！）
await queue.push({ orderId: "o1" }, {
  priority: -5,
  delayMs: 0,
  maxAttempts: 3,
  backoff: { type: "exponential", delayMs: 1000 },
  jobId: "dedup-o1", // 可选幂等去重（仅对 waiting/delayed/active 去重）
  removeOnComplete: false,
});

// 批量入队 & 单条 GROUP BY 统计 & 死信重试 & 清理
await queue.pushMany([{ payload: { orderId: "o2" } }]);
const stats = await queue.getStats(); // { waiting, active, delayed, completed, failed, total }
await queue.retryFailed();
await queue.clean({ olderThanMs: 86_400_000, states: ["completed", "failed"] });

// 启动托管 Worker（processor 支持可选 AbortSignal；close 支持 shutdownTimeoutMs 默认 30s）
const worker = db.worker(queue, async (job, signal) => {
  return await processOrder(job.payload.orderId, signal);
}, { concurrency: 4, pollIntervalMs: 500, autoHeartbeat: true, shutdownTimeoutMs: 30_000 }).start();

// 分布式 Cron（默认 UTC 时区，支持任意 IANA 时区如 "Asia/Shanghai"）或固定间隔
await queue.schedule("daily-sync", "0 0 * * *", { orderId: "sync" }, { timezone: "UTC" });
await queue.unschedule("daily-sync");
await worker.close();
```

### 6.4 锁 / 限流 / 幂等 / PubSub / Blob / Metrics / Keyv
```ts
// 1. 分布式锁（LockHandle 支持 await using、单调 fencingToken、租约丢失 signal 与 onLost）
await db.withLock("lock:ord:1", async (lock) => {
  if (lock.signal.aborted) return;
  /* lock.fencingToken 可用于防脑裂写入 */
}, { ttlMs: 10_000, waitTimeoutMs: 5_000 });

// 2. 滑动窗口限流（prefix 隔离同表不同限流器；拒绝时 current 不含未消耗 tokens）
const limiter = db.rateLimiter({ windowMs: 60_000, limit: 100, prefix: "api" });
const r = await limiter.consume("ip:1.2.3.4", 1); // { allowed, remaining, resetMs, retryAfterMs, current, limit }

// 3. 幂等守护（支持 fingerprint 防载荷串用；strictLease 默认 true，丢租约抛 KvdbIdempotencyError）
await db.idempotent(`pay:${orderId}`, async () => charge(orderId), {
  ttlMs: 86_400_000,
  fingerprint: requestHash,
});

// 4. Pub/Sub & Watch（Subscription 支持 await using；onError 可观测错误）
await using sub = await users.watch("u1", (evt) => console.log(evt.type, evt.key, evt.value));
const ps = db.pubsub({ onError: (err, ctx) => console.error(ctx, err) });
await using msgSub = await ps.subscribe("alerts", (payload) => console.log(payload));
await ps.publish("alerts", { level: "warn" });

// 5. 大对象分块（自动 SHA-256 校验；禁止与 softDelete: true 混用；定期回收孤立分块）
await assets.putBlobStream("archive.bin", readableStream, { chunkSize: 256 * 1024 });
for await (const chunk of assets.getBlobStream("archive.bin")) { /* O(1) RAM */ }
await BlobStorage.gcOrphans(assets, { graceMs: 5 * 60_000 });

// 6. 可观测性指标 & Keyv 适配
const metrics = db.getMetrics(); // 含 errors 计数
const keyvAdapter = users.asKeyv();
```

---

## 7. 结构化错误处理 (`isKvdbError`)

```ts
import { isKvdbError, isWriteContentionError, KvdbNotFoundError, KvdbConflictError } from "kvdb-sdk";

try {
  await users.getOrThrow("missing");
} catch (err) {
  if (isKvdbError(err, "NOT_FOUND")) { /* 精准判别 detailCode 或 code */ }
  if (isWriteContentionError(err)) { /* 跨 5 驱动统一识别写竞争/死锁/重复键 */ }
  if (err instanceof KvdbConflictError) { /* insert 冲突 */ }
}
```
错误基类 `KvdbError` 及子类：`KvdbConnectionError`、`KvdbQueryError`、`KvdbSerializationError`、`KvdbUnsupportedError`、`KvdbConfigError`、`KvdbSchemaError`、`KvdbMigrationError`、`KvdbQueueError`、`KvdbLockError`、`KvdbRateLimitError`、`KvdbIdempotencyError`、`KvdbNotFoundError`、`KvdbConflictError`、`KvdbTimeoutError`。

---

## 8. 高频踩坑清单（AI 生成代码前必查）

1. **`table.set` 没有单对象重载，且禁止传 `undefined`**：写 `table.set(key, value, { keys })`，或用 `table.insert(value)`；删除必须显式调用 `table.delete(key)`（`set(k, undefined)` 抛 `KvdbSerializationError`）。
2. **`updateRecord` 回调签名**：接收 `{ value, keys, expiresAt? } | undefined`，返回 `{ value?, keys?, ttlMs?, autoSyncKeys? }`（已彻底移除 `columns`、`InferSchemaColumns`、`QueueColumns`）。
3. **统一术语约定**：全仓统一使用 **`keys`**（`schema.keys`、`set(..., { keys })`、`record.keys`、`insert().keys`、`where: { keys: ..., value: ... }`、`countByKey()`、`InferSchemaKeys`、`QueueKeys`、`KeyDefinition`、`validateMultiKeySchema`、`validateKeyValues`）。
4. **`Queue` & `Cron` 规则**：入队是 `push()` 不是 `add()`；载荷字段是 `job.payload` 不是 `job.data`；`priority` **越小越优先**；`Cron` **默认 `"UTC"` 时区**。
5. **`Cache` 生命周期与参数**：谁创建谁关闭（外部传入的 `new Cache(...)` 不会被 `db.close()` / `dropTable()` 关闭）；`Cache.wrap` 第三参数必须是 `{ ttlMs, refreshThreshold? }` 对象；`MemoryStore` 只收 `{ max }`。
6. **严格序列化**：禁止写入 `Set` / `Map` / `RegExp` / `Error` / `Buffer` / `Uint8Array` 等非 JSON 内置对象（直接抛 `KvdbSerializationError`，不再静默存成 `{}` 或 `{ type: "Buffer", data: [...] }`）；`SQL $eq` 不接受对象/数组；`$like` 最多 12 个通配段。
7. **动态加非空列**：`addKey` 设 `nullable: false` 时必须带 `default`。
8. **禁止在无索引 KV 表大范围 `find`**：高频查询请用 `defineSchema` + `schemaTable`（配合 `path` 自动同步），并用 `explain()` 确认是否命中物理列。
9. **`autoBatch` 默认开启且 `adaptive: true`**：空闲单笔写微任务 ~0ms 刷盘，高并发自动切回 20ms / 50 条窗口折叠；关键表（订单/支付等）可按表传 `autoBatch: false` 直写落盘；外部 SQL 直读前需 `await table.flush()`；停机务必 `await db.close()` 或用 `await using`（`close()` 会抛出未成功的 flush 错误）。
10. **`BlobStorage` 与 `softDelete: true` 互斥**：不要在同一张表混用。

---

## 9. 本地维护与热修复 SOP

1. 在仓库根目录执行，并确认 Git / 认证配置与远程仓库匹配。
2. 遵循 `AGENTS.md`（先读 `docs/AI/SESSION_STATE.md`），保持模块化与零未使用变量。
3. 验证命令：`pnpm typecheck:strict && pnpm test && pnpm build && pnpm examples`
4. 多引擎实库合规（需 Docker）：`pnpm test:compliance:all`
5. 不要擅自 `git commit` 或 `git push`，除非用户显式要求。
