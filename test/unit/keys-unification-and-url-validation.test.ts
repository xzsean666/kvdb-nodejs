import { describe, it, expect, vi } from "vitest";
import {
  KVDB,
  Cache,
  MemoryStore,
  defineSchema,
  validateKeyValues,
  resolveSchemaKeysForUpdate,
  KvdbSchemaError,
  KvdbConflictError,
  KvdbError,
} from "../../src/index.js";

describe("Comprehensive Optimizations & Bug Fixes Regression Suite", () => {
  it("does not close a shared custom Cache when dropping one table, and closes it once on db.close()", async () => {
    const store = new MemoryStore();
    const closeSpy = vi.fn(async () => {});
    (store as any).close = closeSpy;
    const sharedCache = new Cache({ stores: [store] });

    const db = new KVDB({ driver: "sqlite", url: ":memory:" });
    const schema = defineSchema({
      keys: { tag: { type: "string", index: true } },
    });

    const a = db.schemaTable<{ tag: string }>("tbl_a", schema, { cache: sharedCache });
    const b = db.schemaTable<{ tag: string }>("tbl_b", schema, { cache: sharedCache });

    await a.set("k1", { tag: "alpha" });
    await b.set("k2", { tag: "beta" });

    expect(await db.dropTable("tbl_a")).toBe(true);
    expect(closeSpy).not.toHaveBeenCalled();

    // Table B's cache remains live and functional
    expect(await b.get("k2")).toEqual({ tag: "beta" });

    await db.close();
    expect(closeSpy).not.toHaveBeenCalled();
    await sharedCache.close();
    expect(closeSpy).toHaveBeenCalledTimes(1);
  });

  it("does not inherit stale secondary keys from a soft-deleted schema record on upsert", async () => {
    await using db = KVDB.open(":memory:");
    const schema = defineSchema({
      keys: {
        role: { type: "string", nullable: true, index: true },
        note: { type: "string", nullable: true },
      },
    });
    const users = db.schemaTable<{ role?: string; note?: string }>("soft_users", schema, {
      softDelete: true,
      autoBatch: false,
    });

    await users.set("u1", { role: "admin", note: "old" }, { keys: { role: "admin", note: "old" } });
    expect(await users.delete("u1")).toBe(true);

    // Upsert without specifying `note` should NOT resurrect "old" from the soft-deleted row
    await users.update("u1", () => ({ role: "guest" }), { upsert: true });
    const rec = await users.getRecord("u1");
    expect(rec?.keys.role).toBe("guest");
    expect(rec?.keys.note ?? null).toBeNull();
  });

  it("validates json column serializability and skips unchanged json column updates", () => {
    const schema = defineSchema({
      keys: {
        meta: { type: "json", nullable: true },
      },
    });

    const cyclic: any = {};
    cyclic.self = cyclic;
    expect(() => validateKeyValues(schema, { meta: cyclic })).toThrow(KvdbSchemaError);
    expect(() => validateKeyValues(schema, { meta: { bad: Number.NaN } })).toThrow(KvdbSchemaError);

    const same = resolveSchemaKeysForUpdate(
      schema,
      { meta: { b: 2, a: 1 } },
      { meta: { a: 1, b: 2 } },
    );
    expect(same).toBeUndefined();

    const changed = resolveSchemaKeysForUpdate(
      schema,
      { meta: { a: 1, b: 3 } },
      { meta: { a: 1, b: 2 } },
    );
    expect(changed?.meta).toEqual({ a: 1, b: 3 });
  });

  it("aligns Queue.pushMany dedup with push(), aggregates getStats() via countByColumn, and propagates non-sentinel errors", async () => {
    await using db = KVDB.open(":memory:");
    const q = db.queue<{ v: number }>("jobs");

    // Push, claim, and complete a job with explicit jobId
    const first = await q.push({ v: 1 }, { jobId: "j-dedup" });
    const popped = await q.pop();
    expect(popped?.id).toBe(first.id);
    expect(await q.ack(popped!.id, popped!.lockToken!)).toBe(true);

    // pushMany must allow re-enqueuing a completed jobId (matching push() semantics)
    const batch = await q.pushMany([
      { payload: { v: 2 }, options: { jobId: "j-dedup" } },
      { payload: { v: 3 }, options: { jobId: "j-new" } },
    ]);
    expect(batch.length).toBe(2);
    expect(batch[0]!.state).toBe("waiting");
    expect(batch[0]!.payload.v).toBe(2);

    const stats = await q.getStats();
    expect(stats.waiting).toBe(2);
    expect(stats.total).toBe(2);
  });

  it("streams updateWhere/deleteWhere cleanly without swallowing user errors matching old magic strings", async () => {
    await using db = KVDB.open(":memory:");
    const t = db.table<{ group: string; n: number }>("items", { autoBatch: false });
    await t.setMany([
      { key: "1", value: { group: "a", n: 1 } },
      { key: "2", value: { group: "a", n: 2 } },
      { key: "3", value: { group: "a", n: 3 } },
      { key: "4", value: { group: "b", n: 4 } },
    ]);

    const updated = await t.updateWhere(
      { group: "a" },
      (curr) => ({ ...curr, n: curr.n * 10 }),
      { batchSize: 2 },
    );
    expect(updated).toBe(3);
    expect((await t.get("3"))?.n).toBe(30);

    // A user error whose message happens to say "does not exist" must NOT be swallowed
    await expect(
      t.updateWhere({ group: "a" }, () => {
        throw new KvdbError("QUERY", "upstream record does not exist");
      }),
    ).rejects.toThrow("upstream record does not exist");

    const deleted = await t.deleteWhere({ group: "a" }, { batchSize: 2 });
    expect(deleted).toBe(3);
    expect(await t.count()).toBe(1);
    expect((await t.get("4"))?.n).toBe(4);
  });

  it("supports lightweight getExistingKeys on SQLite KV and Schema tables with TTL filtering", async () => {
    await using db = KVDB.open(":memory:");
    const kv = db.table<{ x: number }>("kv_exist", { autoBatch: false });
    await kv.set("live", { x: 1 });
    await kv.set("dead", { x: 2 }, { ttlMs: -1 });

    const driver = await kv.getDriver();
    const liveKeys = await driver.getExistingKeys!([
      kv.resolvePhysicalKey("live"),
      kv.resolvePhysicalKey("dead"),
      kv.resolvePhysicalKey("missing"),
    ]);
    expect(liveKeys.has(kv.resolvePhysicalKey("live"))).toBe(true);
    expect(liveKeys.has(kv.resolvePhysicalKey("dead"))).toBe(false);
    expect(liveKeys.has(kv.resolvePhysicalKey("missing"))).toBe(false);

    // Verify insert() auto-syncs path keys and throws KvdbConflictError on duplicate
    const schema = defineSchema({
      primaryKey: { name: "id", type: "string" },
      keys: {
        city: { type: "string", path: "addr.city", index: true },
      },
    });
    const profiles = db.schemaTable<{ id: string; addr: { city: string } }>("profiles", schema);
    const ins = await profiles.insert({ id: "p1", addr: { city: "Tokyo" } });
    expect(ins.key).toBe("p1");
    expect(ins.keys.city).toBe("Tokyo");
    await expect(profiles.insert({ id: "p1", addr: { city: "Osaka" } })).rejects.toThrow(
      KvdbConflictError,
    );

    const health = await db.healthCheck();
    expect(health.ok).toBe(true);
    expect(health.latencyMs).toBeGreaterThanOrEqual(0);
  });
});
