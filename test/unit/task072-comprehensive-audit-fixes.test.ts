import { describe, it, expect, vi } from "vitest";
import {
  KVDB,
  Cache,
  MemoryStore,
  Cacheable,
  setDefaultCache,
  clearDefaultCache,
  defineSchema,
  parseCronExpression,
  getNextCronTime,
  KvdbConfigError,
  KvdbQueryError,
  KvdbConnectionError,
  KvdbRateLimitError,
  MetricsCollector,
  RedisDriver,
} from "../../src/index.js";
import { parseSelectPaths, setProjectedValue } from "../../src/query/projection.js";
import { parseWhere, parseFindOptions } from "../../src/query/parser.js";
import { compileWhere } from "../../src/query/compiler.js";
import { PostgresDialect } from "../../src/drivers/postgres/dialect.js";
import { MysqlDriver } from "../../src/drivers/mysql/mysql-driver.js";
import { compileMongoFilter } from "../../src/drivers/mongodb/compiler.js";

describe("Comprehensive Audit Fixes Regression Suite (TASK-072)", () => {
  it("does not leak Cache activeWrites when serializeFast throws in set() or setMany()", async () => {
    const l1 = new MemoryStore({ max: 100 });
    const l2 = new MemoryStore({ max: 100 });
    const cache = new Cache({ stores: [l1, l2] });

    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;

    await expect(cache.set("k1", cyclic)).rejects.toThrow();
    await expect(
      cache.setMany([
        { key: "k2", value: { ok: true } },
        { key: "k3", value: cyclic },
      ]),
    ).rejects.toThrow();

    // Seed L2 directly and verify L2+ reads still work (not permanently masked by activeWrites)
    await l2.set("k1", JSON.stringify({ from: "l2" }));
    await l2.set("k2", JSON.stringify({ from: "l2" }));
    await l2.set("k3", JSON.stringify({ from: "l2" }));

    expect(await cache.get("k1")).toEqual({ from: "l2" });
    expect(await cache.get("k2")).toEqual({ from: "l2" });
    expect(await cache.get("k3")).toEqual({ from: "l2" });

    await cache.close();
    await expect(cache.get("k1")).rejects.toThrow(KvdbConnectionError);
  });

  it("handles Symbol.for methods, private methods, and CacheableKey delimiter escaping in @Cacheable", async () => {
    const cache = new Cache({ stores: [new MemoryStore({ max: 100 })] });
    setDefaultCache(cache);
    const sharedSym = Symbol.for("kvdb.test.sharedMethod");

    try {
      let calls = 0;
      class SvcA {
        @Cacheable({ ttlMs: 10_000 })
        async [sharedSym](a: string, b?: string) {
          calls++;
          return `${a}|${b ?? ""}|${calls}`;
        }

        @Cacheable({ ttlMs: 10_000 })
        async #secret() {
          calls++;
          return `A:${calls}`;
        }

        readSecret() {
          return this.#secret();
        }
      }

      class SvcB {
        @Cacheable({ ttlMs: 10_000 })
        async #secret() {
          calls++;
          return `B:${calls}`;
        }

        readSecret() {
          return this.#secret();
        }
      }

      const a = new SvcA();
      const b = new SvcB();

      // Registered symbol must not throw WeakMap TypeError
      expect(await a[sharedSym]("x", "y")).toBe("x|y|1");
      expect(await a[sharedSym]("x", "y")).toBe("x|y|1");

      // Private methods across classes must not collide
      expect(await a.readSecret()).toBe("A:2");
      expect(await b.readSecret()).toBe("B:3");

      // CacheableKey delimiter injection must not collide with two separate args
      const r1 = await a[sharedSym]({ cacheKey: '"x","y"' } as unknown as string);
      const r2 = await a[sharedSym]("x", "y");
      expect(r1).not.toBe(r2);
    } finally {
      clearDefaultCache();
      await cache.close();
    }
  });

  it("propagates query.keys in paginate(), soft-delete count(), and soft-delete post-pagination", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const schema = defineSchema({
      keys: { group: { type: "string", index: true } },
    });
    const t = db.schemaTable<{ group: string; n: number }>("items_keys", schema, {
      softDelete: true,
    });

    await t.set("a1", { group: "a", n: 1 });
    await t.set("a2", { group: "a", n: 2 });
    await t.set("b1", { group: "b", n: 3 });
    await t.delete("a2");

    const page = await t.paginate({ keys: { group: "a" }, page: 1, pageSize: 10 });
    expect(page.total).toBe(1);
    expect(page.items.map((r) => r.key)).toEqual(["a1"]);

    expect(await t.count({ keys: { group: "a" } })).toBe(1);
    const limited = await t.find({ keys: { group: "a" }, limit: 1 });
    expect(limited.map((r) => r.key)).toEqual(["a1"]);
  });

  it("respects autoSyncKeys: false and beforeWrite key resync in Table.updateRecord()", async () => {
    await using db = KVDB.open(":memory:", {
      autoBatch: false,
      plugins: [
        {
          name: "rewrite-tag",
          setup(ctx) {
            ctx.on("beforeWrite", (payload) => {
              if (
                payload.namespace === "ur_sync" &&
                payload.value &&
                typeof payload.value === "object" &&
                !Array.isArray(payload.value)
              ) {
                const v = payload.value as Record<string, unknown>;
                if (v.rewrite === true) {
                  return { ...payload, value: { ...v, tag: "rewritten" } };
                }
              }
              return payload;
            });
          },
        },
      ],
    });
    const schema = defineSchema({
      keys: { tag: { type: "string", index: true } },
    });
    const t = db.schemaTable<{ tag: string; rewrite?: boolean }>("ur_sync", schema);

    await t.set("k1", { tag: "orig" });
    await t.updateRecord("k1", () => ({ value: { tag: "ignored" }, autoSyncKeys: false }));
    expect((await t.getRecord("k1"))?.keys?.tag).toBe("orig");

    await t.updateRecord("k1", () => ({ value: { tag: "before", rewrite: true } }));
    expect((await t.getRecord("k1"))?.keys?.tag).toBe("rewritten");
  });

  it("discovers registered schema in KVDB.alterTable() without poisoning tableCache", async () => {
    const db1 = KVDB.open(":memory:");
    const schema = defineSchema({
      keys: { status: { type: "string", index: true } },
    });
    const s1 = db1.schemaTable<{ status: string }>("orders_alt", schema);
    await s1.set("o1", { status: "new" });

    expect((await s1.getRecord("o1"))?.keys?.status).toBe("new");
    await db1.close();

    // Test fresh KVDB instance sharing a temp file path via alterTable first
    const fs = await import("node:fs");
    const os = await import("node:os");
    const path = await import("node:path");
    const tmpFile = path.join(os.tmpdir(), `kvdb-alt-${Date.now()}-${Math.random()}.db`);
    try {
      const a = KVDB.open(tmpFile);
      const tA = a.schemaTable<{ status: string }>("shared_tbl", schema);
      await tA.set("x1", { status: "ok" });
      await a.close();

      await using b = KVDB.open(tmpFile);
      await b.alterTable("shared_tbl", { addKeys: { extra: { type: "string", nullable: true } } });
      const tB = b.table<{ status: string }>("shared_tbl");
      expect((await tB.getRecord("x1"))?.keys?.status).toBe("ok");
    } finally {
      for (const suffix of ["", "-wal", "-shm"]) {
        fs.rmSync(`${tmpFile}${suffix}`, { force: true });
      }
    }
  });

  it("treats Keyv ttl=0 as no expiry and protects cron parser & metrics", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const t = db.table<string>("keyv_ttl");
    const kv = t.asKeyv();
    await kv.set("forever", "yes", 0);
    expect(await kv.get("forever")).toBe("yes");

    expect(() => parseCronExpression("toString")).toThrow(KvdbConfigError);
    expect(() => parseCronExpression("constructor")).toThrow(KvdbConfigError);
    expect(() => parseCronExpression("__proto__")).toThrow(KvdbConfigError);
    expect(() => getNextCronTime("@daily", Number.NaN)).toThrow(KvdbConfigError);
    expect(getNextCronTime("@DAILY", Date.UTC(2026, 0, 1, 0, 0, 0))).toBeGreaterThan(
      Date.UTC(2026, 0, 1, 0, 0, 0),
    );

    const slowCalls: unknown[] = [];
    const metrics = new MetricsCollector();
    metrics.configureSlowQuery(0, (info) => slowCalls.push(info));
    metrics.recordLock(true, false);
    expect(slowCalls).toHaveLength(0);
  });

  it("enforces projection bounds, query guards, and dialect quoting/Mongo ReDoS limits", () => {
    expect(() => parseSelectPaths(["items.1000000000"])).toThrow(KvdbQueryError);
    const out: Record<string, unknown> = {};
    setProjectedValue(
      out,
      { source: "items.1000000", segments: [{ key: "items" }, { index: 1_000_000 }] },
      "boom",
    );
    expect(out.items).toBeUndefined();
    setProjectedValue(
      out,
      { source: "items.-1", segments: [{ key: "items" }, { index: -1 }] },
      "boom",
    );
    expect(out.items).toBeUndefined();

    expect(() => parseFindOptions({ sort: Array.from({ length: 17 }, (_, i) => ({ path: `f${i}` })) })).toThrow(
      KvdbQueryError,
    );

    const pgDialect = new PostgresDialect("value", new Set(["meta"]));
    const compiled = compileWhere(parseWhere({ NULL: "hit" }), pgDialect);
    expect(compiled.sql).toContain('"NULL"');

    const jsonSort = pgDialect.sortTarget({ sourceKind: "column", source: "meta", segments: [] });
    expect(jsonSort.formatParam?.("hello")).toBe('"hello"');
    const textSort = pgDialect.sortTarget({ sourceKind: "column", source: "name", segments: [] });
    expect(textSort.formatParam?.("hello")).toBe("hello");

    expect(() => compileWhere(parseWhere({ a: { $ne: { nested: 1 } } }), pgDialect)).toThrow(KvdbQueryError);
    expect(() =>
      compileMongoFilter(parseWhere({ name: { $like: "%a%b%c%d%e%f%g%h%i%j%k%l%m%" } })),
    ).toThrow(KvdbQueryError);
  });

  it("fixes SQLite boolean countByColumn, ttlMs<=0 UNIQUE slot release, and Queue pushMany/unschedule races", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const schema = defineSchema({
      keys: {
        email: { type: "string", index: { unique: true } },
        active: { type: "boolean", index: true },
      },
    });
    const users = db.schemaTable<{ email: string; active: boolean }>("users_uniq", schema);
    await users.set("u1", { email: "a@x.com", active: true });
    await users.set("u2", { email: "b@x.com", active: false });
    expect(await users.countByColumn("active")).toEqual({ true: 1, false: 1 });

    // Setting ttlMs <= 0 deletes immediately so UNIQUE slot is free
    await users.set("u1", { email: "a@x.com", active: true }, { ttlMs: 0 });
    await users.set("u3", { email: "a@x.com", active: true });
    expect((await users.getBy("email", "a@x.com"))?.key).toBe("u3");

    // Queue pushMany must not reset active job with same jobId
    const q = db.queue<{ v: number }>("audit_q");
    const j = await q.push({ v: 1 }, { jobId: "j1" });
    const active = await q.pop();
    expect(active?.id).toBe(j.id);
    const batch = await q.pushMany([{ payload: { v: 99 }, options: { jobId: "j1" } }]);
    expect(batch[0]?.state).toBe("active");
    expect(batch[0]?.payload.v).toBe(1);
    expect(await q.ack(active!.id, active!.lockToken!)).toBe(true);

    // Schedule validation & unschedule cleanup
    await expect(q.schedule("bad", { everyMs: 0 }, { v: 1 })).rejects.toThrow(KvdbConfigError);
    await q.schedule("s1", { everyMs: 60_000 }, { v: 2 });
    await q.unschedule("s1");
    expect(await q.listScheduled()).toHaveLength(0);
  });

  it("handles Redis pttl=-2 expiry race and invalid rate-limit params, plus MySQL setMany dedup", async () => {
    const fakeRedis = {
      pipeline: () => ({
        pttl: () => {},
        exec: async () => [[null, -2], [null, -1]],
      }),
      mget: async () => ["expired_val", "live_val"],
      eval: vi.fn(),
    } as any;
    const redisDriver = new RedisDriver(fakeRedis, "test:");
    const got = await redisDriver.getMany(["k_exp", "k_live"]);
    expect(got).toEqual([undefined, { value: "live_val", expiresAt: undefined }]);
    await expect(redisDriver.nativeRateLimitConsume!("cur", "prev", 1, 0, 10, 0)).rejects.toThrow(
      KvdbRateLimitError,
    );
    await expect(redisDriver.nativeRateLimitConsume!("cur", "prev", -1, 1000, 10, 0)).rejects.toThrow(
      KvdbRateLimitError,
    );

    const executed: Array<{ sql: string; params: unknown[] }> = [];
    const fakePool = {
      getConnection: async () => ({
        beginTransaction: async () => {},
        commit: async () => {},
        rollback: async () => {},
        release: () => {},
        query: async (sql: string, params: unknown[] = []) => {
          executed.push({ sql, params });
          return [{ affectedRows: 1 }];
        },
      }),
    } as any;
    const mysqlDriver = new MysqlDriver(fakePool, "kvdb_kv");
    await mysqlDriver.setMany([
      { key: "k", value: '"old"', ttlMs: 1000 },
      { key: "k", value: '"new"', ttlMs: 0 },
    ]);
    // Last write wins: expired key "k" must only be deleted, never re-inserted with "old"
    expect(executed.some((q) => q.sql.includes("DELETE FROM"))).toBe(true);
    expect(executed.some((q) => q.sql.includes("INSERT INTO"))).toBe(false);
  });
});
