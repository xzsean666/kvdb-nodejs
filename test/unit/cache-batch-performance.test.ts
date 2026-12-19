import { describe, it, expect, vi } from "vitest";
import { KVDB } from "../../src/core/kvdb.js";
import { Cache } from "../../src/cache/cache.js";
import { MemoryStore } from "../../src/cache/stores/memory-store.js";
import { WriteBatcher } from "../../src/core/batcher.js";
import type { KVStore } from "../../src/cache/types.js";

describe("TASK-048: Hot-Path Serialization, Cache & Batching Optimizations", () => {
  it("uses O(1) epoch versioning for queryCache invalidation without scanning/deleteByPrefix", async () => {
    const cache = new Cache({ stores: [new MemoryStore({ max: 200 })] });
    const deleteByPrefixSpy = vi.spyOn(cache, "deleteByPrefix");

    const db = new KVDB({
      driver: "sqlite",
      url: ":memory:",
      autoBatch: false,
      cache,
    });

    const users = db.table<{ name: string; age: number }>("users", { queryCache: true });
    await users.set("u1", { name: "Alice", age: 30 });

    const r1 = await users.find({ where: { age: { $gte: 20 } } });
    expect(r1).toHaveLength(1);
    expect(await users.count({ where: { age: { $gte: 20 } } })).toBe(1);

    // Mutate and confirm query cache invalidates in O(1) without calling deleteByPrefix
    await users.set("u2", { name: "Bob", age: 25 });
    expect(deleteByPrefixSpy).not.toHaveBeenCalled();

    const r2 = await users.find({ where: { age: { $gte: 20 } } });
    expect(r2).toHaveLength(2);
    expect(await users.count({ where: { age: { $gte: 20 } } })).toBe(2);

    await db.close();
  });

  it("prevents Cache.readRaw() from backfilling stale L2 data after concurrent delete/set", async () => {
    const l1 = new MemoryStore();
    let releaseL2!: () => void;
    const l2Gate = new Promise<void>((r) => {
      releaseL2 = r;
    });

    const l2: KVStore = {
      async get(key) {
        if (key === "k1") {
          await l2Gate;
          return { value: '"stale-l2"' };
        }
        return undefined;
      },
      async set() {},
      async delete() {
        return true;
      },
      async has() {
        return false;
      },
      async clear() {},
    };

    const cache = new Cache({ stores: [l1, l2] });
    const readPromise = cache.get<string>("k1");

    // Yield to allow readRaw to enter L2 get()
    await Promise.resolve();
    await Promise.resolve();

    // Concurrent update while L2 read is in-flight
    await cache.set("k1", "fresh-l1");
    releaseL2();

    const result = await readPromise;
    expect(result).toBe("fresh-l1");
    expect(await cache.get<string>("k1")).toBe("fresh-l1");
  });

  it("Table.getMany() reads from cache and backfills missing entries", async () => {
    const cache = new Cache({ stores: [new MemoryStore()] });
    const db = new KVDB({
      driver: "sqlite",
      url: ":memory:",
      autoBatch: false,
      cache,
    });

    const t = db.table<{ n: number }>("items");
    await t.set("a", { n: 1 });
    await t.set("b", { n: 2 });

    // Simulate cold cache on "b"
    await cache.delete("items:b");

    const driver = await (t as any).deps.getDriver();
    const getManySpy = vi.spyOn(driver, "getMany");

    const first = await t.getMany(["a", "b", "missing"]);
    expect(first).toEqual([{ n: 1 }, { n: 2 }, undefined]);
    // Only missing/cold keys ("b", "missing") should hit driver.getMany
    expect(getManySpy).toHaveBeenCalledTimes(1);
    expect(getManySpy).toHaveBeenCalledWith(["items:b", "items:missing"]);

    // Now "a" and "b" are both warm; fetching ["a", "b"] skips driver entirely
    getManySpy.mockClear();
    const second = await t.getMany(["a", "b"]);
    expect(second).toEqual([{ n: 1 }, { n: 2 }]);
    expect(getManySpy).not.toHaveBeenCalled();

    await db.close();
  });

  it("serializes Table.update() with concurrent Table.set() under autoBatch", async () => {
    const db = new KVDB({
      driver: "sqlite",
      url: ":memory:",
      autoBatch: { maxBatchSize: 20, maxWaitMs: 25 },
    });
    const t = db.table<{ count: number }>("counters");
    await t.set("c1", { count: 1 });
    await t.flush();

    // Trigger direct update (when pending buffer is empty) and immediate concurrent set
    const pUpdate = t.update("c1", (curr) => ({ count: curr.count + 10 }));
    const pSet = t.set("c1", { count: 999 });

    await Promise.all([pUpdate, pSet]);
    await t.flush();

    expect(await t.get("c1")).toEqual({ count: 999 });
    await db.close();
  });

  it("WriteBatcher backpressure loops until pendingCount drops below maxBufferSize", async () => {
    let flushes = 0;
    const batcher = new WriteBatcher<number>(
      async () => {
        flushes++;
        await new Promise((r) => setTimeout(r, 15));
      },
      { maxBatchSize: 2, maxWaitMs: 50, maxBufferSize: 2, coalesce: false },
    );

    await Promise.all([
      batcher.enqueue({ key: "k1", value: 1 }),
      batcher.enqueue({ key: "k2", value: 2 }),
      batcher.enqueue({ key: "k3", value: 3 }),
      batcher.enqueue({ key: "k4", value: 4 }),
    ]);
    await batcher.flush();
    expect(flushes).toBeGreaterThanOrEqual(2);
  });

  it("records sub-millisecond fractional latency metrics and covers batch/find operations", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:", autoBatch: false });
    const t = db.table<{ v: number }>("metrics_test");

    await t.setMany([
      { key: "k1", value: { v: 1 } },
      { key: "k2", value: { v: 2 } },
    ]);
    await t.getMany(["k1", "k2"]);
    await t.find({ where: { v: { $gte: 1 } } });
    await t.count();
    await t.deleteMany(["k1", "k2"]);

    const m = db.getMetrics();
    expect(m.writes).toBe(1);
    expect(m.reads).toBe(3); // getMany + find + count
    expect(m.deletes).toBe(1);
    expect(m.latency.maxMs).toBeGreaterThan(0);

    await db.close();
  });
});
