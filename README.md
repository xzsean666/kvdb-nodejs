# kvdb-sdk

A **developer- and AI-friendly**, multi-driver **KV Database SDK** for Node.js (>=22/24/26):
a unified, production-reliable data interface across **SQLite / PostgreSQL / MongoDB / Redis / MySQL**, featuring JSON value storage with native JSON-field querying, dynamic multi-key secondary indexing, TTL expiration, prefix scans, micro-batch write coalescing, reliable task queues, distributed locks, rate limiters, idempotency guards, pub/sub change-watching, chunked blob streaming, APM metrics, an independent cache system, and TC39 standard decorator caching — fully typed in TypeScript.

> **Positioning:** `kvdb-sdk` is built for **AI-friendliness, ease of use, zero-infra startup, and production reliability** — **not** to replace mature specialized tools (use Drizzle/Prisma/Kysely for complex relational JOINs, BullMQ/Temporal for large-scale distributed queues, or dedicated Redis clusters for extreme-throughput workloads).
>
> **Project docs:** start with [`AGENTS.md`](./AGENTS.md), then
> [`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md),
> [`docs/SPEC.md`](./docs/SPEC.md), [`docs/BUILD.md`](./docs/BUILD.md),
> and AI skill guidelines in [`docs/AI/SKILL.md`](./docs/AI/SKILL.md).  
> Current status / backlog: [`docs/AI/SESSION_STATE.md`](./docs/AI/SESSION_STATE.md).

---

## Installation

```bash
pnpm add kvdb-sdk

# SQLite is built directly into Node.js (node:sqlite) — ZERO dependencies, ZERO compilation!
# Install only the remote backends you actually use (optional peer dependencies)
pnpm add pg               # PostgreSQL
pnpm add mongodb          # MongoDB
pnpm add ioredis          # Redis
pnpm add mysql2           # MySQL / MariaDB
```

---

## Quick Start

```ts
import { KVDB, defineSchema } from "kvdb-sdk";

// Zero-config URL auto-detection + native `await using` cleanup
await using db = KVDB.open(process.env.DATABASE_URL ?? "./data.db", { tablePrefix: "app_" });
const users = db.table<{ name: string; profile: { age: number } }>("users");

// Basic CRUD with TTL
await users.set("u1", { name: "Ann", profile: { age: 20 } }, { ttlMs: 60_000 });
const u = await users.get("u1");

// Mongo-style JSON field queries & diagnostics
const adults = await users.find({ where: { "profile.age": { $gt: 18 } } });
const plan = await users.explain({ where: { "profile.age": { $gt: 18 } } });
```

> **Defaults & Gotchas at a Glance**
> - **Recommended path (v2.0.0 — zero historical baggage)**: `KVDB.open(...)` → `defineSchema(...)` + `db.schemaTable(...)` → `insert()` / `getBy()` / `find()`. **`keys`** is the single canonical term everywhere (legacy `columns` aliases and `InferSchemaColumns`/`QueueColumns` have been removed).
> - **`autoBatch` is ON by default with `adaptive: true`**: idle/single writes flush on the next microtask (~0ms latency, minimizing exposure window), while concurrent bursts automatically coalesce into the 20ms / 50-write batch window. `KVDB.close()` surfaces any flush failure instead of swallowing it. For strict immediate per-write durability on critical tables (e.g. orders/payments), pass `autoBatch: false`; call `await table.flush()` before reading from an external SQL client.
> - **Explicit deletes & strict defaults**: `table.set(k, undefined)` throws `KvdbSerializationError` (use `table.delete(k)`); caller-passed `Cache` instances are owned and closed by the caller; `idempotent()` defaults to `strictLease: true`; `RateLimiter` reports pre-rejection `current` + `retryAfterMs`; `Cron` defaults to `"UTC"`.
> - **Queue `priority`**: lower number = higher priority (`-10` runs before `0` and `10`).
> - **Strict URL schemes**: `KVDB.open()` throws `KvdbConfigError` on unrecognized `scheme://` URLs (e.g. `postgre://...`) instead of silently creating a local SQLite file.

---

## Dynamic Multi-Keys & Native Physical Indexes

Break out of single string key constraints. Map high-frequency search keys directly into physical columns or top-level fields backed by native B-Tree indexes:

```ts
import { KVDB, defineSchema } from "kvdb-sdk";

// Single-source-of-truth schema with automatic TypeScript inference & dotted `path` auto-sync
const tokenSchema = defineSchema({
  primaryKey: { name: "address", type: "string" },
  keys: {
    symbol: { type: "string", index: true },
    chainId: { type: "string", path: "network.chainId", index: true },
  },
  indexes: [{ keys: ["chainId", "symbol"] }],
});

const tokens = db.schemaTable<{ address: string; symbol: string; network: { chainId: string } }>(
  "tokens",
  tokenSchema,
);

// Zero-boilerplate insert (extracts primary key + auto-syncs secondary keys)
await tokens.insert({
  address: "0x123",
  symbol: "ETH",
  network: { chainId: "ethereum" },
});
const eth = await tokens.getBy("symbol", "ETH");

// Zero-downtime dynamic key extension & B-Tree index creation at runtime
await tokens.addKey("isL2", { type: "boolean", default: false, index: true });
```

---

## Production-Ready Features & Developer Extensions

### 1. Reliable Task Queue (Zero External Brokers Needed)
Built on physical tables with atomic leases, visibility timeouts, exponential backoff retries, dead-letter recovery, and concurrency control:

```ts
const emailQueue = db.queue<{ to: string; subject: string }>("emails");

// Producer: enqueue with priority (lower = higher priority), delay, or backoff
await emailQueue.push(
  { to: "alice@example.com", subject: "Welcome!" },
  { priority: -5, maxAttempts: 5, backoff: { type: "exponential", delayMs: 1000 } }
);

// Consumer: managed worker runner with concurrency & auto-heartbeat
const worker = db.worker(emailQueue, async (job) => {
  await sendEmail(job.payload.to, job.payload.subject);
}, { concurrency: 4 }).start();

await worker.close();
```

### 2. Distributed Locks & Mutex
Cross-process mutual exclusion with lease auto-heartbeat renewals and token guards:

```ts
const result = await db.withLock("lock:order:1001", async (lock) => {
  return await processOrder(1001);
}, { ttlMs: 10_000, waitTimeoutMs: 5_000 });
```

### 3. High-Performance Sliding Window Rate Limiter
Sub-millisecond sliding window traffic estimation with $O(1)$ memory complexity:

```ts
const limiter = db.rateLimiter({ windowMs: 60_000, limit: 100 });
const result = await limiter.consume("ip:192.168.1.1");
if (!result.allowed) {
  throw new Error(`Rate limit exceeded. Retry in ${result.retryAfterMs}ms`);
}
```

### 4. Idempotency Execution Guard
Prevents duplicate processing on payments or webhook deliveries:

```ts
const order = await db.idempotent("payment:tx_987654", async () => {
  return await chargeCard();
}, { ttlMs: 86_400_000 });
```

### 5. Distributed Cron Scheduler
Standard 5-segment Cron scheduling built on `Queue` (at-least-once delivery with best-effort `jobId` deduplication; keep nodes in UTC with NTP sync):

```ts
await emailQueue.schedule("weekly-report", "0 9 * * 1", { type: "weekly" });
```

### 6. Logical Soft-Delete & Instant Restore
Transparently filter deleted records with one-click restore capabilities:

```ts
const posts = db.table("posts", { softDelete: true });
await posts.delete("post-1"); // Marks _deletedAt
const post = await posts.get("post-1"); // undefined
await posts.restore("post-1"); // Restores data
```

### 7. Pub/Sub & Table Key-Watching
Cross-process and local event bus for real-time change notifications:

```ts
const sub = await users.watch("u1", (event) => {
  console.log(`User u1 changed: ${event.type}`);
});
// Later: await sub.unsubscribe();
```

### 8. Chunked Blob Storage
Automatically slice large buffers, images, or documents into 256KB chunks to bypass MongoDB 16MB or MySQL packet size limits:

```ts
await users.putBlob("avatar-u1", imageBuffer, { contentType: "image/png" });
const buffer = await users.getBlob("avatar-u1");
```

### 9. Built-in Observability & APM Metrics
Real-time throughput, cache hit ratios, and sliding window latency percentiles (P95/P99):

```ts
const metrics = db.getMetrics();
console.log(`P95 Latency: ${metrics.latency.p95Ms}ms, Cache Hit Ratio: ${metrics.cacheHitRatio}`);
```

### 10. Standalone Cache + TC39 Decorators
Multi-tier caching with SWR (Stale-While-Revalidate) and SingleFlight deduplication:

```ts
import { Cache, Cacheable, setDefaultCache } from "kvdb-sdk";

const cache = new Cache({ stores: ["memory", "sqlite-memory"] });
setDefaultCache(cache);

class UserService {
  @Cacheable({ ttlMs: 30_000 })
  async getUser(id: string) {
    return { id };
  }
}
```

### 11. Keyv / Web Framework Ecosystem Adapter
Plug KVDB directly into Apollo Server, Cache-Manager, or Unstorage:

```ts
import { createKeyvAdapter } from "kvdb-sdk";
const keyvAdapter = createKeyvAdapter(users);
```

---

## When to Use (and When Not To)

- **Great fit:**
  - MVPs, full-stack apps, internal tools, CLIs, and AI-agent services that want **zero-infra startup** (SQLite built into Node.js) with a clean path to PostgreSQL / MySQL / MongoDB / Redis.
  - Key-value + JSON document workloads that need a few fast secondary indexes (`defineSchema` / Multi-Key) and lightweight built-in primitives (queue, lock, rate limit, idempotency, cache) without running extra middleware.
  - AI-assisted codebases that benefit from explicit, predictable, strongly-typed contracts and small cognitive modules.
- **Use a specialized tool instead:**
  - Complex relational schemas, heavy multi-table JOINs, or analytical SQL → **Drizzle / Prisma / Kysely**.
  - High-scale distributed job orchestration, DAG workflows, or dashboards → **BullMQ / Temporal**.
  - Extreme-throughput, multi-region distributed caching or gateway rate limiting → **dedicated Redis cluster / API gateway**.

---

## Quality & Status

- **Node.js Compatibility**: Certified for Node.js 22.13+, 24, and 26 (native `node:sqlite` built-in with zero C++ compilation steps).
- **Subpath Imports**: Tree-shakeable entrypoints for `kvdb-sdk`, `kvdb-sdk/cache`, `kvdb-sdk/sqlite`, `kvdb-sdk/postgres`, `kvdb-sdk/mysql`, `kvdb-sdk/mongodb`, `kvdb-sdk/redis`, `kvdb-sdk/queue`, and `kvdb-sdk/decorators`.
- **Test Suite**: **60 test files** (52 unit, 5 compliance, 2 e2e, 1 integration) covering core logic, multi-key engines, security/concurrency hardening, transactions, streaming cursors, DX primitives, and extensions. Local run without Docker executes **54 passed / 6 skipped files (478 passed / 54 skipped tests)**; remote DB suites run in Docker/CI.
- **Full-Database Compliance Suite**: Dockerized end-to-end tests covering SQLite, PostgreSQL, MongoDB, Redis, and MySQL (`scripts/run-docker-compliance.sh`).
- **Examples**: 27 real-world runnable examples (`pnpm examples`).

---

## Development

```bash
pnpm install
pnpm typecheck
pnpm test
pnpm examples
pnpm test:compliance:all   # Runs full multi-database compliance tests via Docker
pnpm build
```

---

## License

[MIT](./LICENSE) · [Changelog](./CHANGELOG.md) · [Contributing](./CONTRIBUTING.md)
