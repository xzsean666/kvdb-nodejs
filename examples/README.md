# kvdb-sdk examples

Runnable, self-contained examples covering the whole API surface. Each file is
heavily commented and imports the package exactly as a real consumer would
(`import { KVDB } from "kvdb-sdk"`).

## Running

Examples are TypeScript and run via [`tsx`](https://github.com/privatenumber/tsx)
(installed as a dev dependency). Build once so the package entry exists, then run
any example:

```bash
pnpm build                                  # build dist/ (the kvdb-sdk entry)
pnpm example examples/01-quickstart.ts      # run one
pnpm examples                               # run them all, each in its own process
```

> Why `tsx` and not bare `node`? The decorator examples use TC39 decorators,
> which need a transform that Node's type-stripping doesn't do. `tsx` handles
> decorators and TS imports uniformly.

## The examples

| File | Shows |
|---|---|
| `01-quickstart.ts` | open a db, set/get/exists/delete, `undefined`-is-delete |
| `02-json-query.ts` | `find` with `$gt/$or/$in/$exists/$ne`, sort, limit |
| `03-ttl.ts` | per-entry TTL, lazy expiry, `purgeExpired`, background cleanup |
| `04-batch.ts` | `setMany` / `getMany` / `deleteMany` |
| `05-prefix-scan.ts` | `getByPrefix` / `deleteByPrefix`, key grouping |
| `06-namespaces.ts` | namespace isolation, scoped `find`/`clear`, `tablePrefix` |
| `07-postgresql.ts` | the PostgreSQL backend + `raw()` escape hatch (real connection) |
| `08-indexes-and-performance.ts` | `indexes` option, `ensureIndex`, `autoIndex` |
| `09-point-read-cache.ts` | attach a point-read cache to a Table |
| `10-decorator-cache.ts` | `@Cacheable` / `@CacheClear` method decorators |
| `11-tiered-cache.ts` | standalone tiered `Cache` + `wrap()` |
| `12-plugins-hooks.ts` | plugins and lifecycle hooks (audit/rewrite) |
| `13-multiple-databases.ts` | multiple independent KVDB instances |
| `14-error-handling.ts` | typed errors (`KvdbConfigError`, `KvdbQueryError`, …) |
| `15-update.ts` | partial `update` — shallow-merge / function patch, TTL preserved |
| `16-dynamic-multi-keys.ts` | dynamic multi-keys, primary/secondary indexes, O(1) point lookup, schema evolution |
| `17-mongodb.ts` | native MongoDB driver, document mapping, B-Tree index acceleration, multi-key collection |
| `18-ecommerce-orders.ts` | real-world e-commerce system: integer PK, secondary keys, composite index, partial updates, pagination |
| `19-schema-evolution-migrations.ts` | zero-downtime live schema evolution, default value backfilling, composite indexes, idempotency |
| `20-cache-stampede-and-swr.ts` | cache stampede (thundering herd) request collapsing, stale-while-revalidate (SWR), tiered caching |
| `21-practical-plugins-encryption-metrics.ts` | production plugins: execution latency metrics & transparent sensitive field encryption |
| `22-auto-batch-coalescing.ts` | micro-batch write coalescing, RYW overlay, and adaptive flushing |
| `23-reliable-task-queue.ts` | persistent task queue, Worker concurrency, backoff retries, and dead-letter recovery |
| `24-query-cache-and-invalidation.ts` | query cache epoch invalidation across KV and schema tables |
| `25-redis-kv-and-cache.ts` | Redis driver, TTL, Lua fast-paths, and cache store usage |
| `26-mysql-kv-and-multikey.ts` | MySQL driver, KV CRUD, Multi-Key schema tables, and atomic row locks |
| `27-production-dx-ergonomics.ts` | `KVDB.open`, `await using`, `defineSchema`, `insert()`, `getOrSet`, `paginate`, and typed errors |

## Database-backed examples (PostgreSQL, MongoDB, Redis & MySQL)

`07`, `17`, `25`, and `26` connect to real database servers when credentials are provided in the environment or `.env.test`, and cleanly skip otherwise:

```bash
# PostgreSQL example
PG_DATABASE_URL=postgres://user:pass@host:5432/db pnpm example examples/07-postgresql.ts

# MongoDB example
MONGO_URL=mongodb://localhost:27017/test pnpm example examples/17-mongodb.ts

# Redis example
REDIS_URL=redis://localhost:6379 pnpm example examples/25-redis-kv-and-cache.ts

# MySQL example
MYSQL_URL=mysql://root:pass@localhost:3306/db pnpm example examples/26-mysql-kv-and-multikey.ts
```
