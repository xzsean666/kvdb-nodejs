import { afterEach, describe, expect, it } from "vitest";
import { KVDB } from "../../src/core/kvdb.js";
import { Cache } from "../../src/cache/cache.js";
import { MemoryStore } from "../../src/cache/stores/memory-store.js";
import { KvdbQueryError, KvdbUnsupportedError } from "../../src/core/errors.js";
import { parseWhere } from "../../src/query/parser.js";
import { evaluateQuery } from "../../src/query/evaluator.js";
import { compileMongoFilter } from "../../src/drivers/mongodb/compiler.js";

describe("TASK-050: Explicit Transactions, Query Operators/Select, Watch & Queue Resilience", () => {
  const dbs: KVDB[] = [];

  afterEach(async () => {
    while (dbs.length > 0) {
      await dbs.pop()!.close().catch(() => {});
    }
  });

  it("db.transaction() commits atomically, rolls back on throw, supports nesting, and protects cache", async () => {
    const cache = new Cache({ stores: [new MemoryStore()] });
    const db = new KVDB({
      driver: "sqlite",
      url: ":memory:",
      cache,
      autoBatch: { maxBatchSize: 20, maxWaitMs: 50 },
    });
    dbs.push(db);

    const accounts = db.table<{ balance: number }>("accounts");
    const audit = db.table<{ note: string }, { accountId: string }>("audit", {
      schema: {
        primaryKey: { name: "id", type: "string" },
        keys: { accountId: { type: "string", index: true } },
      },
    });

    await accounts.set("alice", { balance: 100 });
    await accounts.set("bob", { balance: 50 });

    // Successful multi-table transaction
    await db.transaction(async () => {
      const a = await accounts.get("alice");
      const b = await accounts.get("bob");
      await accounts.set("alice", { balance: a!.balance - 30 });
      await accounts.set("bob", { balance: b!.balance + 30 });
      await audit.set("tx1", { note: "transfer 30" }, { keys: { accountId: "alice" } });

      // Nested transaction (savepoint) that rolls back internally without aborting outer tx
      await expect(
        db.transaction(async () => {
          await accounts.set("bob", { balance: 9999 });
          throw new Error("inner abort");
        }),
      ).rejects.toThrow("inner abort");
    });

    expect(await accounts.get("alice")).toEqual({ balance: 70 });
    expect(await accounts.get("bob")).toEqual({ balance: 80 });
    expect(await audit.get("tx1")).toEqual({ note: "transfer 30" });

    // Failed outer transaction rolls back all writes and does not pollute cache
    await expect(
      db.transaction(async () => {
        await accounts.set("alice", { balance: 0 });
        await audit.set("tx2", { note: "should rollback" }, { keys: { accountId: "alice" } });
        throw new Error("boom");
      }),
    ).rejects.toThrow("boom");

    expect(await accounts.get("alice")).toEqual({ balance: 70 });
    expect(await audit.get("tx2")).toBeUndefined();
  });

  it("throws KvdbUnsupportedError when driver does not implement transaction()", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:" });
    dbs.push(db);
    (db as any).factory = {
      provider: "redis",
      capabilities: {
        nativeTtl: true,
        jsonQuery: "none",
        managesOwnPool: true,
        supportsTransactions: false,
        supportsPrefixScan: true,
      },
      connect: async () => ({
        provider: "redis",
        capabilities: {
          nativeTtl: true,
          jsonQuery: "none",
          managesOwnPool: true,
          supportsTransactions: false,
          supportsPrefixScan: true,
        },
        get: async () => undefined,
        set: async () => {},
        delete: async () => false,
        has: async () => false,
        clear: async () => {},
        getByPrefix: async () => [],
        deleteByPrefix: async () => 0,
        find: async () => [],
        ensureIndex: async () => {},
        purgeExpired: async () => 0,
        raw: () => ({}),
        close: async () => {},
      }),
    };

    await expect(db.transaction(async () => {})).rejects.toThrow(KvdbUnsupportedError);
  });

  it("supports $startsWith, $contains, $like and select projection consistently across SQL, evaluator, and Mongo compiler", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:", autoBatch: false });
    dbs.push(db);
    const docs = db.table<{ name: string; code: string | number; meta: { tag: string; secret: string } }>("docs");

    await docs.setMany([
      { key: "1", value: { name: "alpha_100%", code: "PRE_abc", meta: { tag: "prod", secret: "x" } } },
      { key: "2", value: { name: "beta_test", code: 12345, meta: { tag: "dev", secret: "y" } } },
      { key: "3", value: { name: "gamma_alpha", code: "PRE_xyz", meta: { tag: "prod", secret: "z" } } },
    ]);

    // $startsWith escapes % and _ literally and ignores numeric values
    const startsWithRes = await docs.find({
      where: { name: { $startsWith: "alpha_100%" } },
      select: ["name", "meta.tag"],
    });
    expect(startsWithRes).toEqual([
      { key: "1", value: { name: "alpha_100%", meta: { tag: "prod" } } },
    ]);

    // Numeric code 12345 must NOT match string $startsWith: "1"
    const numRes = await docs.find({ where: { code: { $startsWith: "1" } } });
    expect(numRes).toHaveLength(0);

    // $contains
    const containsRes = await docs.find({
      where: { name: { $contains: "alpha" } },
      sort: [{ path: "name", direction: "asc" }],
    });
    expect(containsRes.map((r) => r.key)).toEqual(["1", "3"]);

    // $like with SQL wildcards and select projection on cursor
    const likeCursorOut: unknown[] = [];
    for await (const item of docs.findCursor({
      where: { code: { $like: "PRE_%" } },
      select: ["code"],
    })) {
      likeCursorOut.push(item);
    }
    expect(likeCursorOut).toHaveLength(2);
    expect((likeCursorOut[0] as any).value).not.toHaveProperty("meta");

    // Prototype pollution check in select
    await expect(docs.find({ select: ["__proto__.polluted"] })).rejects.toThrow(KvdbQueryError);

    // Evaluator & Mongo compiler parity
    const ast = parseWhere({ name: { $startsWith: "a.b", $contains: "c", $like: "a%d" } });
    expect(evaluateQuery(ast, { name: "a.bcd" })).toBe(true);
    expect(evaluateQuery(ast, { name: "x.bcd" })).toBe(false);

    const mongoFilter = compileMongoFilter(ast);
    expect(JSON.stringify(mongoFilter)).toContain("$regex");
  });

  it("Table.watch captures update, increment, setMany, and deleteMany mutations", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:", autoBatch: false });
    dbs.push(db);
    const items = db.table<{ count: number }>("watched");

    const events: Array<{ key: string; type: string; value?: { count: number } }> = [];
    const sub = await items.watch("*", (evt) => {
      events.push({ key: evt.key, type: evt.type, value: evt.value });
    });

    await items.setMany([
      { key: "k1", value: { count: 1 } },
      { key: "k2", value: { count: 2 } },
    ]);
    await items.update("k1", { count: 10 });
    await items.increment("k1", 5, { path: "count" });
    await items.deleteMany(["k2"]);

    await new Promise((r) => setTimeout(r, 30));

    expect(events.some((e) => e.key === "k1" && e.type === "set" && e.value?.count === 1)).toBe(true);
    expect(events.some((e) => e.key === "k1" && e.type === "set" && e.value?.count === 10)).toBe(true);
    expect(events.some((e) => e.key === "k1" && e.type === "set" && e.value?.count === 15)).toBe(true);
    expect(events.some((e) => e.key === "k2" && e.type === "delete")).toBe(true);

    await sub.unsubscribe();
  });

  it("Queue deduplicates duplicate jobId, rejects expired heartbeat, and advances cron on pop", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:" });
    dbs.push(db);
    const queue = db.queue<{ v: number }>("resilient-q");

    const j1 = await queue.push({ v: 1 }, { jobId: "dedup-1" });
    const popped = await queue.pop({ visibilityTimeoutMs: 100 });
    expect(popped?.id).toBe(j1.id);

    // Pushing duplicate jobId while active must NOT overwrite the active job
    const jDup = await queue.push({ v: 999 }, { jobId: "dedup-1" });
    expect(jDup.state).toBe("active");
    expect(jDup.payload.v).toBe(1);

    // Heartbeat after lease expiration returns false
    await new Promise((r) => setTimeout(r, 120));
    expect(await queue.heartbeat(popped!.id, popped!.lockToken!, 1000)).toBe(false);

    // Clean up expired job on a separate queue for isolated cron test
    const cronQueue = db.queue<{ v: number }>("resilient-cron-q");
    await cronQueue.schedule("tick", { everyMs: 60_000 }, { v: 7 });
    const schedTable = db.table<any>("_kvdb_queue_resilient-cron-q");
    const scheduled = await schedTable.findRecords({
      where: { state: "delayed" },
    });
    expect(scheduled).toHaveLength(1);
    const firstSchedId = String(scheduled[0]!.key);
    await schedTable.update(firstSchedId, (c: any) => c, {
      keys: { runAt: Date.now() - 10 },
    });

    const claimedSched = await cronQueue.pop();
    expect(claimedSched?.id).toBe(firstSchedId);

    // Even before ack(), next occurrence was proactively scheduled
    const afterPop = await cronQueue.getStats();
    expect(afterPop.delayed).toBe(1);
    expect(afterPop.active).toBe(1);
  });
});
