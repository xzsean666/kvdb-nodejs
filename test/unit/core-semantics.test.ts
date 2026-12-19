import type { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, it } from "vitest";
import { Cache } from "../../src/cache/cache.js";
import { MemoryStore } from "../../src/cache/stores/memory-store.js";
import { SqliteCacheStore } from "../../src/cache/stores/sqlite-store.js";
import { WriteBatcher } from "../../src/core/batcher.js";
import { KVDB } from "../../src/core/kvdb.js";
import { evaluateQuery } from "../../src/query/evaluator.js";
import { parseWhere } from "../../src/query/parser.js";
import { getNextCronTime } from "../../src/schedule/cron-parser.js";

describe("TASK-044: Core Semantics, Lifecycle & Query Consistency", () => {
  const openDbs: KVDB[] = [];

  afterEach(async () => {
    while (openDbs.length > 0) {
      await openDbs.pop()!.close().catch(() => {});
    }
  });

  it("softDelete enforces semantics across deleteMany, update, restore (arrays + TTL), limit/offset, count, and queryCache", async () => {
    const db = new KVDB({
      driver: "sqlite",
      url: ":memory:",
      autoBatch: false,
    });
    openDbs.push(db);

    const t = db.table<any>("items", { softDelete: true, queryCache: true });
    await t.set("a", { name: "alpha", n: 1 }, { ttlMs: 30_000 });
    await t.set("b", { name: "beta", n: 2 });
    await t.set("c", { name: "gamma", n: 3 });
    await t.set("zarr", [10, 20, 30]);

    // Warm query cache
    expect(await t.count()).toBe(4);
    expect((await t.find({ limit: 2 })).map((r) => r.key)).toEqual(["a", "b"]);

    // Soft-delete first item & array item
    expect(await t.delete("a")).toBe(true);
    expect(await t.delete("zarr")).toBe(true);
    expect(await t.count()).toBe(2);

    // Offset & limit must skip soft-deleted items rather than returning empty/short page before filter
    const page = await t.find({ offset: 0, limit: 2, sort: [{ path: "n", direction: "asc" }] });
    expect(page.map((r) => r.key)).toEqual(["b", "c"]);

    // Updating a soft-deleted record throws missing/QUERY error (same as non-existent key)
    await expect(t.update("a", { n: 99 })).rejects.toThrow(/Cannot update key/);

    // deleteMany respects softDelete
    expect(await t.deleteMany(["b"])).toBe(1);
    expect(await t.deleteMany(["b"])).toBe(0);
    expect(await t.count()).toBe(1);

    // Restore preserves array value & TTL
    expect(await t.restore("zarr")).toBe(true);
    expect(await t.get("zarr")).toEqual([10, 20, 30]);

    expect(await t.restore("a")).toBe(true);
    expect(await t.get("a")).toEqual({ name: "alpha", n: 1 });
    const raw = (await db.raw()) as DatabaseSync;
    const rowA = raw
      .prepare("SELECT expires_at FROM kvdb_kv WHERE key = 'items:a'")
      .get() as { expires_at: number | null };
    expect(rowA.expires_at).toBeGreaterThan(Date.now());
  });

  it("rejects mismatched softDelete table options and enforces TTL<=0/NaN eviction in caches", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:" });
    openDbs.push(db);

    db.table("users", { softDelete: true });
    expect(() => db.table("users", { softDelete: false })).toThrow(/softDelete/i);

    const mem = new MemoryStore();
    await mem.set("k1", "v1", 60_000);
    await mem.set("k1", "v2", 0);
    expect(await mem.get("k1")).toBeUndefined();
    await mem.set("k1", "v3", Number.NaN);
    expect(await mem.get("k1")).toBeUndefined();

    const sq = new SqliteCacheStore({ file: ":memory:" });
    await sq.set("k1", "v1", 60_000);
    await sq.set("k1", "v2", -5);
    expect(await sq.get("k1")).toBeUndefined();
    await sq.close();
    await sq.close(); // idempotent close
  });

  it("Cache.wrap fences stale computation against concurrent set/delete", async () => {
    const store = new MemoryStore();
    const cache = new Cache({ stores: [store] });

    let resolveFetch!: (val: string) => void;
    const pendingFetch = new Promise<string>((resolve) => {
      resolveFetch = resolve;
    });

    const wrapPromise = cache.wrap("user:1", async () => pendingFetch, { ttlMs: 10_000 });
    // Yield microtasks so wrap checks cache and invokes fn()
    await Promise.resolve();
    await Promise.resolve();

    // Concurrent mutation while fn() is in-flight
    await cache.set("user:1", "fresh", 10_000);

    resolveFetch("stale");
    await wrapPromise;
    expect(await cache.get("user:1")).toBe("fresh");
  });

  it("WriteBatcher coalesce=false resolves overridden delete as false and only fails affected flush batch", async () => {
    let callCount = 0;
    const batcher = new WriteBatcher<string>(
      async () => {
        callCount++;
        if (callCount === 1) throw new Error("transient batch 1 failure");
        return { deletedKeys: new Set() };
      },
      { coalesce: false, maxBatchSize: 10, maxWaitMs: 5 },
    );

    const pDel = batcher.enqueueDelete("k1");
    const pSet = batcher.enqueue({ key: "k1", value: "v1" });
    await expect(pDel).rejects.toThrow("transient batch 1 failure");
    await expect(pSet).rejects.toThrow("transient batch 1 failure");

    // Second batch is independent and succeeds
    const pSet2 = batcher.enqueue({ key: "k2", value: "v2" });
    await expect(pSet2).resolves.toBeUndefined();

    // Coalesced delete -> set: prior delete is superseded, so its promise resolves false
    const batcher2 = new WriteBatcher<string>(
      async () => ({ deletedKeys: new Set(["k3"]) }),
      { coalesce: true, maxBatchSize: 10, maxWaitMs: 50 },
    );
    const d3 = batcher2.enqueueDelete("k3");
    const s3 = batcher2.enqueue({ key: "k3", value: "v3" });
    await batcher2.flush();
    expect(await d3).toBe(false);
    await expect(s3).resolves.toBeUndefined();
  });

  it("KVDB.close() flushes buffered writes and rejects subsequent driver access", async () => {
    const db = new KVDB({
      driver: "sqlite",
      url: ":memory:",
      autoBatch: { maxWaitMs: 500, maxBatchSize: 100 },
    });
    const t = db.table<number>("buf");
    const p = t.set("k", 42);
    await db.close();
    await db.close(); // idempotent
    await expect(p).resolves.toBeUndefined();
    await expect(t.get("k")).rejects.toThrow(/closed/i);
  });

  it("Cron parser handles impossible dates, strict integer validation, and Vixie OR DOM/DOW", () => {
    expect(() => getNextCronTime("0 0 31 2 *", Date.UTC(2026, 0, 1))).toThrow(/5 years/i);
    expect(() => getNextCronTime("0 0 5-2 * *", Date.UTC(2026, 0, 1))).toThrow();
    expect(() => getNextCronTime("0abc 0 * * *", Date.UTC(2026, 0, 1))).toThrow();
    expect(() => getNextCronTime("0 0 * * *", Number.NaN)).toThrow();

    // Both DOM=15 and DOW=1 (Monday): matches either the 15th or any Monday (Vixie OR, UTC default)
    const from = Date.UTC(2026, 5, 1, 0, 0, 0, 0); // June 1, 2026 is Monday
    const next = new Date(getNextCronTime("0 12 15 * 1", from));
    expect(next.getUTCDate()).toBe(1);
    expect(next.getUTCHours()).toBe(12);
  });

  it("Query evaluator & SQLite compiler align on $ne: null and string lexicographic comparison", async () => {
    const missing = { name: "alice" };
    const explicitNull = { name: "bob", tag: null };
    const present = { name: "charlie", tag: "ok" };

    const qNeNull = parseWhere({ tag: { $ne: null } });
    expect(evaluateQuery(qNeNull, missing)).toBe(false);
    expect(evaluateQuery(qNeNull, explicitNull)).toBe(false);
    expect(evaluateQuery(qNeNull, present)).toBe(true);

    const qStrRange = parseWhere({ name: { $gt: "a", $lt: "c" } });
    expect(evaluateQuery(qStrRange, missing)).toBe(true);
    expect(evaluateQuery(qStrRange, present)).toBe(false);

    const db = new KVDB({ driver: "sqlite", url: ":memory:", autoBatch: false });
    openDbs.push(db);
    const docs = db.table<{ name: string; tag?: string | null }>("docs");
    await docs.set("m", missing);
    await docs.set("n", explicitNull);
    await docs.set("p", present);

    const matched = await docs.find({ where: { tag: { $ne: null } } });
    expect(matched.map((r) => r.key)).toEqual(["p"]);

    const strMatched = await docs.find({ where: { name: { $gt: "a", $lt: "c" } }, sort: [{ path: "name", direction: "asc" }] });
    expect(strMatched.map((r) => r.key)).toEqual(["m", "n"]);
  });
});
