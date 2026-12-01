import { describe, it, expect, beforeEach, afterEach } from "vitest";
import {
  KVDB,
  Cache,
  Cacheable,
  CacheClear,
  setDefaultCache,
  clearDefaultCache,
  serialize,
  evolveSchemaAddKey,
  KvdbQueryError,
  KvdbSchemaError,
  KvdbSerializationError,
  KvdbRateLimitError,
  KvdbQueueError,
  KvdbConfigError,
} from "../../src/index.js";
import { parseWhere, parseSchemaWhere, parseSort } from "../../src/query/parser.js";
import { compileMongoFilter } from "../../src/drivers/mongodb/compiler.js";

describe("TASK-042 P0 Security & Concurrency Hardening", () => {
  let db: KVDB;

  beforeEach(() => {
    db = new KVDB({
      driver: "sqlite",
      url: ":memory:",
      cache: { driver: "memory" },
    });
  });

  afterEach(async () => {
    clearDefaultCache();
    await db.close();
  });

  it("blocks SQL injection in evolveSchemaAddKey index name and honors timestamps: false", () => {
    expect(() =>
      evolveSchemaAddKey(
        { keys: { name: { type: "string" } } },
        "email",
        { type: "string", index: { name: 'evil" ON t; DROP TABLE x; --' } },
      ),
    ).toThrow(KvdbSchemaError);

    const evolved = evolveSchemaAddKey(
      { timestamps: false, keys: { name: { type: "string" } } },
      "created_at",
      { type: "integer" },
    );
    expect(evolved.keys.created_at?.type).toBe("integer");
  });

  it("blocks prototype pollution in schema column/sort paths, invalid direction, and deep AST recursion", () => {
    const schema = {
      keys: { meta: { type: "json" as const } },
    };

    expect(() =>
      parseSchemaWhere({ columns: { "meta.__proto__": "evil" } }, schema),
    ).toThrow(KvdbQueryError);

    expect(() =>
      parseSort([{ path: "meta.constructor" }], schema),
    ).toThrow(KvdbQueryError);

    expect(() =>
      parseSort([{ path: "meta.score", direction: "asc; DROP TABLE x" as any }], schema),
    ).toThrow(KvdbQueryError);

    expect(() => parseWhere("not-an-object" as any)).toThrow(KvdbQueryError);
    expect(() => parseWhere({ tags: { $in: "not-an-array" } })).toThrow(KvdbQueryError);

    let deep: Record<string, unknown> = { a: 1 };
    for (let i = 0; i < 80; i++) {
      deep = { $not: deep };
    }
    expect(() => parseWhere(deep)).toThrow(KvdbQueryError);
  });

  it("throws KvdbSerializationError on undefined and chained toJSON depth overflow", () => {
    expect(() => serialize(undefined)).toThrow(KvdbSerializationError);

    const makeChained = (depth: number): { toJSON: () => unknown } => ({
      toJSON: () => (depth <= 0 ? "done" : makeChained(depth - 1)),
    });
    expect(() => serialize(makeChained(70))).toThrow(KvdbSerializationError);
  });

  it("wraps MongoDB $eq object containing $-prefixed keys to prevent operator injection", () => {
    const node = parseWhere({ payload: { $where: "sleep(1000)", safe: 1 } });
    const filter = compileMongoFilter(node);
    expect(filter).toEqual({
      "doc.payload": { $eq: { $where: "sleep(1000)", safe: 1 } },
    });
  });

  it("rejects Object.prototype property names in getRecordByKey", async () => {
    const t = db.table("proto_check", {
      schema: { keys: { email: { type: "string", index: true } } },
    });
    await t.set("1", { ok: true }, { keys: { email: "a@b.com" } });
    await expect(t.getBy("toString", "x")).rejects.toThrow(KvdbConfigError);
  });

  it("prevents expired lock release from destroying another owner's active lock TTL", async () => {
    const lockA = await db.acquireLock("res:1", { ttlMs: 80, autoHeartbeat: false });
    expect(lockA).not.toBeNull();

    await new Promise((r) => setTimeout(r, 120));

    const lockB = await db.acquireLock("res:1", { ttlMs: 5000, autoHeartbeat: false });
    expect(lockB).not.toBeNull();

    // Expired lockA release must fail and leave lockB intact
    const releasedA = await lockA!.release();
    expect(releasedA).toBe(false);

    // lockC must NOT be able to steal lockB
    const lockC = await db.acquireLock("res:1", {
      ttlMs: 5000,
      waitTimeoutMs: 60,
      retryIntervalMs: 20,
      autoHeartbeat: false,
    });
    expect(lockC).toBeNull();
    expect(await lockB!.release()).toBe(true);
  });

  it("prevents RateLimiter negative or zero token bypass", async () => {
    const limiter = db.rateLimiter({ windowMs: 1000, limit: 5 });
    await expect(limiter.consume("u1", -5)).rejects.toThrow(KvdbRateLimitError);
    await expect(limiter.consume("u1", 0)).rejects.toThrow(KvdbRateLimitError);
    await expect(limiter.consume("u1", Number.NaN)).rejects.toThrow(KvdbRateLimitError);
  });

  it("idempotent succeeds even when KVDB instance cache is enabled", async () => {
    let runs = 0;
    const [r1, r2] = await Promise.all([
      db.idempotent("idem:cached", async () => {
        await new Promise((r) => setTimeout(r, 40));
        return ++runs;
      }),
      (async () => {
        await new Promise((r) => setTimeout(r, 10));
        return db.idempotent("idem:cached", async () => ++runs, {
          timeoutMs: 1000,
          retryIntervalMs: 20,
        });
      })(),
    ]);
    expect(runs).toBe(1);
    expect(r1).toBe(1);
    expect(r2).toBe(1);
  });

  it("dead-letters stalled queue jobs after maxAttempts and supports colons in schedule names", async () => {
    const q = db.queue<{ v: number }>("q:ns", { defaultMaxAttempts: 1 });
    const job = await q.push({ v: 1 });
    const popped = await q.pop({ visibilityTimeoutMs: 50 });
    expect(popped?.id).toBe(job.id);

    await new Promise((r) => setTimeout(r, 80));

    // Next pop sees expired lease with attempts >= maxAttempts -> transitions to failed instead of infinite retry
    expect(await q.pop()).toBeUndefined();
    const after = await q.getJob(job.id);
    expect(after?.state).toBe("failed");

    await expect(q.ack(job.id, popped!.lockToken!)).rejects.toThrow(KvdbQueueError);

    // Colon in schedule name works cleanly
    const sched = await q.schedule("daily:report", { everyMs: 50 }, { v: 2 });
    expect(sched.name).toBe("daily:report");
    const firstRun = await new Promise<ReturnType<typeof q.pop>>((resolve) =>
      setTimeout(() => resolve(q.pop()), 70),
    );
    expect(firstRun).toBeDefined();
    expect(await q.ack(firstRun!.id, firstRun!.lockToken!)).toBe(true);
    const stats = await q.getStats();
    expect(stats.delayed + stats.waiting).toBeGreaterThanOrEqual(1);
  });

  it("isolates @Cacheable static methods across classes and validates cache before @CacheClear runs", async () => {
    const cache = new Cache({ driver: "memory" });
    setDefaultCache(cache);

    class ClassA {
      @Cacheable()
      static async getVal(id: string) {
        return `A:${id}`;
      }
    }
    class ClassB {
      @Cacheable()
      static async getVal(id: string) {
        return `B:${id}`;
      }
    }

    expect(await ClassA.getVal("1")).toBe("A:1");
    expect(await ClassB.getVal("1")).toBe("B:1");

    clearDefaultCache();
    let mutated = false;
    class Service {
      @CacheClear({ cacheKey: "k" })
      async run() {
        mutated = true;
      }
    }
    await expect(new Service().run()).rejects.toThrow(KvdbConfigError);
    expect(mutated).toBe(false);
  });
});
