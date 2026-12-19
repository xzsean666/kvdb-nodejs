import { describe, it, expect, afterEach } from "vitest";
import { KVDB } from "../../src/core/kvdb.js";
import { MongoDriver } from "../../src/drivers/mongodb/mongodb-driver.js";
import { parseWhere } from "../../src/query/parser.js";
import { serialize } from "../../src/core/serializer.js";

describe("TASK-051: Query Select Pushdown, SQLite Event-Loop Yield & Explain", () => {
  const dbs: KVDB[] = [];
  afterEach(async () => {
    while (dbs.length > 0) {
      await dbs.pop()!.close();
    }
  });

  it("pushes down select projection on SQLite KV & SchemaTable preserving nulls, booleans, missing keys, and primitives", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:", autoBatch: false });
    dbs.push(db);
    const kv = db.table<any>("profiles");

    await kv.set("u1", {
      name: "Alice",
      active: false,
      verified: true,
      note: null,
      profile: { age: 29, bio: "x".repeat(500) },
      jsonString: '{"nested":"text"}',
    });
    await kv.set("u2", [1, 2, 3]);

    const rows = await kv.find({
      select: ["name", "active", "verified", "note", "profile.age", "jsonString", "missingField"],
      sort: [{ path: "name", direction: "asc" }],
    });
    expect(rows).toHaveLength(2);
    const byKey = new Map(rows.map((r) => [r.key, r.value]));
    expect(byKey.get("u1")).toEqual({
      name: "Alice",
      active: false,
      verified: true,
      note: null,
      profile: { age: 29 },
      jsonString: '{"nested":"text"}',
    });
    expect("missingField" in byKey.get("u1")).toBe(false);
    expect(byKey.get("u2")).toEqual([1, 2, 3]);

    // Schema table + softDelete interaction
    const users = db.table("schema_users", {
      schema: {
        primaryKey: { name: "id", type: "string" },
        keys: { role: { type: "string", index: true } },
      },
      softDelete: true,
      autoBatch: false,
    });
    await users.set("s1", { name: "Bob", secret: "hidden" }, { keys: { role: "admin" } });
    await users.set("s2", { name: "Eve", secret: "hidden" }, { keys: { role: "admin" } });
    await users.delete("s2");

    const foundSchema = await users.findRecords({
      keys: { role: "admin" },
      select: ["name"],
      limit: 10,
    });
    expect(foundSchema).toHaveLength(1);
    expect(foundSchema[0]!.value).toEqual({ name: "Bob" });
    expect((foundSchema[0]!.value as any)._deletedAt).toBeUndefined();
  });

  it("pushes down select to MongoDB doc.* projection and skips full value string", async () => {
    let capturedOpts: any;
    const mockCursor = {
      sort() {
        return this;
      },
      skip() {
        return this;
      },
      limit() {
        return this;
      },
      async toArray() {
        return [
          { _id: "app:k1", doc: { profile: { age: 30 } } },
          { _id: "app:k2" }, // non-existent selected fields
        ];
      },
      async close() {},
    };
    const fakeCollection = {
      find(_filter: any, opts: any) {
        capturedOpts = opts;
        return mockCursor;
      },
    } as any;

    const driver = new MongoDriver({} as any, {} as any, fakeCollection);
    const res = await driver.find(
      parseWhere({ "profile.age": { $gte: 18 } }),
      { select: ["profile.age"] },
      "app:",
    );

    expect(capturedOpts?.projection).toEqual({
      _id: 1,
      "doc.profile.age": 1,
      value: {
        $cond: {
          if: { $eq: [{ $type: "$doc" }, "object"] },
          then: "$$REMOVE",
          else: "$value",
        },
      },
    });
    expect(res).toEqual([
      { key: "app:k1", value: serialize({ profile: { age: 30 } }) },
      { key: "app:k2", value: "{}" },
    ]);
  });

  it("yields event loop during SQLite findCursor when yieldEvery is specified", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:", autoBatch: false });
    dbs.push(db);
    const items = db.table<{ n: number }>("stream_yield");
    for (let i = 0; i < 6; i++) {
      await items.set(`k${i}`, { n: i });
    }

    let yieldedMidScan = false;
    let countAtYield = -1;
    setImmediate(() => {
      yieldedMidScan = true;
      countAtYield = collected.length;
    });

    const collected: number[] = [];
    for await (const row of items.findCursor({ yieldEvery: 2 })) {
      collected.push(row.value.n);
    }

    expect(collected).toHaveLength(6);
    expect(yieldedMidScan).toBe(true);
    expect(countAtYield).toBeGreaterThanOrEqual(2);
    expect(countAtYield).toBeLessThan(6);
  });

  it("produces accurate diagnostics in table.explain()", async () => {
    const db = new KVDB({
      driver: "sqlite",
      url: ":memory:",
      cache: { driver: "memory" },
      autoBatch: { maxWaitMs: 200, adaptive: false },
    });
    dbs.push(db);
    const kv = db.table("orders", { queryCache: true });
    await kv.set("seed", { total: 10, status: "paid" }); // pre-connect driver cleanly
    const pendingWrite = kv.set("o1", { total: 50, status: "paid" }); // queued in batcher before flush

    const info = await kv.explain({
      where: { status: "paid" },
      select: ["total"],
      sort: [{ path: "total", direction: "desc" }],
    });

    expect(info.provider).toBe("sqlite");
    expect(info.tableType).toBe("kv");
    expect(info.queryCacheEnabled).toBe(true);
    expect(info.pendingBatchCount).toBe(1);
    expect(info.willFlushBatch).toBe(true);
    expect(info.queryCacheHitPossible).toBe(false);
    expect(info.pushedDownSelect).toEqual(["total"]);
    expect(info.hasCustomSort).toBe(true);
    expect(info.compiled?.sql).toContain("status");

    await pendingWrite;
    await kv.flush();
    const info2 = await kv.explain({ where: { status: "paid" } });
    expect(info2.queryCacheHitPossible).toBe(true);
  });
});
