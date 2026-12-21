import { describe, expect, it } from "vitest";
import {
  KVDB,
  Cache,
  MemoryStore,
  defineSchema,
  serialize,
  KvdbQueueError,
  KvdbQueryError,
  KvdbSchemaError,
  KvdbSerializationError,
} from "../../src/index.js";

describe("Audit fixes regression suite (zero-baggage)", () => {
  it("keeps update() and increment() atomic when a beforeWrite hook is registered", async () => {
    await using db = KVDB.open(":memory:", {
      autoBatch: false,
      plugins: [
        {
          name: "async-tagger",
          setup(ctx) {
            ctx.on("beforeWrite", async (payload) => {
              await Promise.resolve();
              const obj = payload.value as Record<string, unknown>;
              return { ...payload, value: { ...obj, tagged: true } };
            });
          },
        },
      ],
    });

    const counters = db.table<{ count: number; tagged?: boolean }>("counters");
    await counters.set("c1", { count: 0 });
    await Promise.all(
      Array.from({ length: 20 }, () =>
        counters.update("c1", (curr) => ({ count: curr.count + 1 })),
      ),
    );
    expect((await counters.get("c1"))?.count).toBe(20);
    expect((await counters.get("c1"))?.tagged).toBe(true);

    const schema = defineSchema({ keys: { n: { type: "integer", path: "count" } } });
    const schemaCounters = db.schemaTable<{ count: number; tagged?: boolean }>(
      "schema_counters",
      schema,
    );
    await schemaCounters.set("s1", { count: 0 });
    await Promise.all(
      Array.from({ length: 20 }, () =>
        schemaCounters.update("s1", (curr) => ({ count: curr.count + 1 })),
      ),
    );
    expect((await schemaCounters.get("s1"))?.count).toBe(20);
    expect((await schemaCounters.getRecord("s1"))?.keys?.n).toBe(20);
  });

  it("cancels stale delayed jobs and ignores superseded schedule tokens on schedule overwrite", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const q = db.queue<{ rev: number }>("sched_overwrite");

    await q.schedule("nightly", { everyMs: 60_000 }, { rev: 1 });
    await q.schedule("nightly", { everyMs: 120_000 }, { rev: 2 });

    const stats = await q.getStats();
    expect(stats.delayed).toBe(1);
    const scheduled = await q.listScheduled();
    expect(scheduled).toHaveLength(1);
    expect(scheduled[0]?.payload).toEqual({ rev: 2 });
  });

  it("prevents Worker.close() leak when never started and blocks restart after close", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const q = db.queue<{ id: string }>("worker_leak");
    const w = db.worker(q, async () => {});

    expect(db.stats().activeWorkers).toBe(1);
    await w.close();
    expect(db.stats().activeWorkers).toBe(0);
    expect(() => w.start()).toThrow(KvdbQueueError);
  });

  it("invalidates stale cache on skipCache: true in sequential autoBatch mode", async () => {
    const cache = new Cache({ stores: [new MemoryStore({ max: 100 })] });
    try {
      await using db = KVDB.open(":memory:", {
        cache,
        autoBatch: { coalesce: false, maxBatchSize: 10, maxWaitMs: 5 },
      });
      const t = db.table<string>("seq_skip_cache");
      await t.set("k1", "v1");
      expect(await t.get("k1")).toBe("v1");

      await t.set("k1", "v2", { skipCache: true });
      await t.flush();
      expect(await t.get("k1")).toBe("v2");
    } finally {
      await cache.close();
    }
  });

  it("returns accurate boolean from dropTable() and avoids polluting tableCache in alterTable()", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });

    expect(await db.dropTable("never_existed")).toBe(false);

    const kv = db.table<string>("plain_kv");
    await kv.set("a", "1");
    expect(await db.dropTable("plain_kv")).toBe(false);
    expect(await kv.get("a")).toBe("1");

    await expect(
      db.alterTable("future_schema", { addKeys: { tag: { type: "string", nullable: true } } }),
    ).rejects.toThrow(KvdbSchemaError);

    // Must not have poisoned tableCache as a basic KV table.
    const schema = defineSchema({ keys: { tag: { type: "string", nullable: true } } });
    const s = db.schemaTable<{ tag: string | null }>("future_schema", schema);
    await s.set("r1", { tag: "ok" });
    expect(await s.countByKey("tag")).toEqual({ ok: 1 });
    expect(await db.dropTable("future_schema")).toBe(true);
    expect(await db.dropTable("future_schema")).toBe(false);
  });

  it("rejects Buffer consistently with Uint8Array in serialize()", () => {
    expect(() => serialize(Buffer.from("hi"))).toThrow(KvdbSerializationError);
    expect(() => serialize({ raw: Buffer.from("hi") })).toThrow(KvdbSerializationError);
    expect(() => serialize(new Uint8Array([1, 2]))).toThrow(KvdbSerializationError);
  });

  it("rejects non-index path segments on arrays in increment()", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const t = db.table<{ items: number[] }>("inc_arr");
    await t.set("a", { items: [1, 2] });
    await expect(t.increment("a", 1, { path: "items.foo" })).rejects.toThrow(KvdbQueryError);
    expect(await t.increment("a", 5, { path: "items.0" })).toBe(6);
    expect((await t.get("a"))?.items[0]).toBe(6);
  });
});
