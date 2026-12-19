import { describe, it, expect, vi } from "vitest";
import { KVDB } from "../../src/core/kvdb.js";
import { Cache } from "../../src/cache/cache.js";
import { MemoryStore } from "../../src/cache/stores/memory-store.js";
import { LockManager } from "../../src/lock/lock.js";
import { KvdbConfigError, KvdbLockError, KvdbIdempotencyError, KvdbQueryError } from "../../src/core/errors.js";
import { parsePath, parseSort } from "../../src/query/parser.js";
import { compileWhere } from "../../src/query/compiler.js";
import { SqliteDialect } from "../../src/drivers/sqlite/dialect.js";
import { PostgresDialect } from "../../src/drivers/postgres/dialect.js";
import { MysqlDialect } from "../../src/drivers/mysql/dialect.js";
import { validateMultiKeySchema } from "../../src/core/table-schema.js";
import { escapeSqlLike } from "../../src/drivers/shared/schema-helpers.js";
import { RedisDriverFactory } from "../../src/drivers/redis/redis-driver.js";

describe("TASK-047: Security, Isolation & Concurrency Hardening", () => {
  it("rejects non-primitive keys on Table CRUD & batch methods (blocks NoSQL operator injection)", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:" });
    const users = db.table("users");

    await expect(users.delete({ $ne: null } as any)).rejects.toThrow(KvdbQueryError);
    await expect(users.get({ $gt: "" } as any)).rejects.toThrow(KvdbQueryError);
    await expect(users.set({ $ne: 1 } as any, { a: 1 })).rejects.toThrow(KvdbQueryError);
    await expect(users.getMany([{ $ne: null } as any])).rejects.toThrow(KvdbQueryError);
    await expect(users.deleteMany([{ $ne: null } as any])).rejects.toThrow(KvdbQueryError);
    await expect(users.getRecord(Number.NaN)).rejects.toThrow(KvdbQueryError);

    await db.close();
  });

  it("isolates internal coordination tables even if user accesses _kvdb_* first", async () => {
    const db = new KVDB({
      driver: "sqlite",
      url: ":memory:",
      autoBatch: { maxBatchSize: 50, maxWaitMs: 50 },
      cache: new Cache({ stores: [new MemoryStore()] }),
    });

    // User opens internal table name before initializing lock/rateLimiter
    const rawLocks = db.table("_kvdb_locks");
    expect(rawLocks.isInternal).toBe(true);
    expect(rawLocks.pendingBatchCount).toBe(0);

    // Explicitly passing internal:true after non-internal opening of normal table rejects
    db.table("normal_tbl");
    expect(() => db.table("normal_tbl", { internal: true })).toThrow(KvdbConfigError);

    // Lock manager still works immediately without 50ms autoBatch delay
    const start = Date.now();
    const handle = await db.acquireLock("res1", { ttlMs: 2000, waitTimeoutMs: 500 });
    expect(handle).not.toBeNull();
    expect(Date.now() - start).toBeLessThan(100);
    await handle!.release();

    await db.close();
  });

  it("prevents LockManager in-flight extend() from resurrecting a released lock", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:" });
    const locker = new LockManager(db);

    const handle = await locker.acquireLock("lock-race", {
      ttlMs: 5000,
      autoHeartbeat: false,
    });
    expect(handle).not.toBeNull();

    await expect(handle!.release()).resolves.toBe(true);
    // Attempting to extend after release must return false and NOT resurrect the lock
    await expect(handle!.extend(5000)).resolves.toBe(false);

    // Another caller can acquire immediately
    const second = await locker.acquireLock("lock-race", {
      ttlMs: 5000,
      waitTimeoutMs: 0,
      autoHeartbeat: false,
    });
    expect(second).not.toBeNull();
    await second!.release();

    // Invalid lock options throw KvdbLockError
    await expect(locker.acquireLock("bad", { ttlMs: 0 })).rejects.toThrow(KvdbLockError);
    await expect(locker.acquireLock("bad", { retryIntervalMs: 0 })).rejects.toThrow(KvdbLockError);

    await db.close();
  });

  it("prevents stale timed-out IdempotencyManager executor from overwriting newer resolved result", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:" });
    let resolveSlow!: (v: string) => void;
    const slowPromise = new Promise<string>((r) => {
      resolveSlow = r;
    });

    // Executor 1 starts and stalls beyond timeoutMs (50ms)
    const p1 = db.idempotent("op-1", () => slowPromise, {
      timeoutMs: 50,
      retryIntervalMs: 10,
      ttlMs: 10_000,
    });

    await new Promise((r) => setTimeout(r, 80));

    // Executor 2 steals stale pending claim and resolves with "fresh-result"
    const r2 = await db.idempotent("op-1", async () => "fresh-result", {
      timeoutMs: 50,
      retryIntervalMs: 10,
      ttlMs: 10_000,
    });
    expect(r2).toBe("fresh-result");

    // Now Executor 1 finally completes after losing its lease -> strictLease throws by default
    resolveSlow("stale-result");
    await expect(p1).rejects.toThrow(KvdbIdempotencyError);

    // Stored idempotent result MUST remain "fresh-result"
    const r3 = await db.idempotent("op-1", async () => "should-not-run", {
      timeoutMs: 50,
      ttlMs: 10_000,
    });
    expect(r3).toBe("fresh-result");

    await expect(
      db.idempotent("bad-opt", async () => 1, { timeoutMs: 0 }),
    ).rejects.toThrow(KvdbIdempotencyError);

    await db.close();
  });

  it("does not pollute RateLimiter counters on rejected requests", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:" });
    const limiter = db.rateLimiter({ windowMs: 1000, limit: 3 });

    expect((await limiter.consume("ip1", 2)).allowed).toBe(true);
    expect((await limiter.consume("ip1", 1)).allowed).toBe(true);

    // Over-limit attempts must be rejected WITHOUT inflating counter past 3
    const denied1 = await limiter.consume("ip1", 1);
    expect(denied1.allowed).toBe(false);
    expect(denied1.current).toBe(3);

    const denied2 = await limiter.consume("ip1", 5);
    expect(denied2.allowed).toBe(false);
    expect(denied2.current).toBe(3);

    const checked = await limiter.check("ip1");
    expect(checked.current).toBe(3);

    await db.close();
  });

  it("redacts empty-user and special-char credentials in healthCheck() and connect errors", async () => {
    const db = new KVDB({
      driver: "postgresql",
      url: "postgresql://127.0.0.1:1/db",
    });
    (db as any).factory = {
      provider: "postgresql",
      capabilities: {
        nativeTtl: false,
        jsonQuery: "pg-jsonb",
        managesOwnPool: true,
        supportsTransactions: true,
        supportsPrefixScan: true,
      },
      connect: vi.fn(async () => {
        throw new Error(
          "connect failed for redis://:p@ss/w0rd@127.0.0.1:6379?password=leak and postgresql://user:sec/ret@db:5432/app",
        );
      }),
    };

    const hc = await db.healthCheck();
    expect(hc.ok).toBe(false);
    expect(hc.error).not.toContain("p@ss/w0rd");
    expect(hc.error).not.toContain("sec/ret");
    expect(hc.error).not.toContain("password=leak");
    expect(hc.error).toContain(":***@");
    expect(hc.error).toContain("password=***");

    await expect(db.table("t").get("k")).rejects.toThrow(/\*\*\*@/);
    await db.close();
  });

  it("does not double-prefix Redis keys when KVDB sets tablePrefix", () => {
    const db = new KVDB({
      driver: "redis",
      url: "redis://127.0.0.1:6379",
      tablePrefix: "prod:",
    });
    const factory = (db as any).factory as RedisDriverFactory;
    expect((factory as any).options.keyPrefix).toBeUndefined();
  });

  it("guards SQL dialects, parser index bounds, sort array, and schema prototype keys", () => {
    expect(() => parsePath("items.999999999999999999999")).toThrow(KvdbQueryError);
    expect(() => parseSort("invalid" as any)).toThrow(KvdbQueryError);

    // Direct AST passed to compiler rejects invalid op
    const sqlite = new SqliteDialect();
    expect(() =>
      compileWhere(
        { kind: "cmp", op: "$bad" as any, path: { source: "a", segments: [{ key: "a" }] }, value: 1 },
        sqlite,
      ),
    ).toThrow(KvdbQueryError);

    // Direct FieldPath passed to dialects escapes quotes safely
    const maliciousPath = {
      source: "x",
      segments: [{ key: "a' OR '1'='1" }],
    };
    expect(sqlite.scalarAt(maliciousPath)).toContain("''");
    expect(new PostgresDialect().scalarAt(maliciousPath)).toContain("''");
    expect(new MysqlDialect().scalarAt(maliciousPath)).toContain("''");

    // escapeSqlLike supports custom escape character '|'
    expect(escapeSqlLike("a|b%c_d", "|")).toBe("a||b|%c|_d");

    // Prototype keys are not treated as valid secondary keys in schema validation
    expect(() =>
      validateMultiKeySchema({
        primaryKey: { name: "id", type: "string" },
        keys: { email: { type: "string" } },
        indexes: [{ keys: ["toString"] }],
      }),
    ).toThrow();
  });
});
