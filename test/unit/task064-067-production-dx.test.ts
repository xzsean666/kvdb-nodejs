import { afterEach, describe, expect, it } from "vitest";
import {
  KVDB,
  defineSchema,
  isKvdbError,
  KvdbNotFoundError,
  KvdbConflictError,
  KvdbTimeoutError,
  detectDriverFromUrl,
  type SlowOperationInfo,
} from "../../src/index.js";

describe("TASK-064~067: Production DX, Ergonomics, Observability & Batch Primitives", () => {
  const dbs: KVDB[] = [];

  afterEach(async () => {
    while (dbs.length > 0) {
      await dbs.pop()!.close().catch(() => {});
    }
  });

  describe("KVDB.open, Auto-Detection, PoolConfig, asyncDispose & Introspection", () => {
    it("detects driver schemes cleanly, exposes capabilities/stats, and supports Symbol.asyncDispose", async () => {
      expect(detectDriverFromUrl("postgres://user:pass@localhost:5432/app")).toBe("postgresql");
      expect(detectDriverFromUrl("postgresql://localhost/app")).toBe("postgresql");
      expect(detectDriverFromUrl("mysql://root@localhost/db")).toBe("mysql");
      expect(detectDriverFromUrl("mariadb://root@localhost/db")).toBe("mysql");
      expect(detectDriverFromUrl("mongodb+srv://cluster.example.com/db")).toBe("mongodb");
      expect(detectDriverFromUrl("rediss://localhost:6380")).toBe("redis");
      expect(detectDriverFromUrl("sqlite::memory:")).toBe("sqlite");
      expect(detectDriverFromUrl("./local.db")).toBe("sqlite");

      // Supports `await using` automatic disposal
      let leakedRef!: KVDB;
      {
        await using scopedDb = KVDB.open("sqlite::memory:", {
          cache: { driver: "memory" },
        });
        leakedRef = scopedDb;
        const users = scopedDb.table<{ name: string }>("users");
        await users.set("u1", { name: "Ada" });

        expect(scopedDb.capabilities().nativeTtl).toBe(false);
        expect(scopedDb.capabilities().jsonQuery).toBe("sqlite-json");
        expect(scopedDb.capabilities().supportsTransactions).toBe(true);
        const snap = scopedDb.stats();
        expect(snap.provider).toBe("sqlite");
        expect(snap.closed).toBe(false);
        expect(snap.tables).toEqual([
          {
            name: "users",
            isInternal: false,
            softDelete: false,
            pendingWrites: 0,
            hasSchema: false,
          },
        ]);
      }
      expect(leakedRef.stats().closed).toBe(true);

      // Symbol.asyncDispose works on LockHandle and PubSub Subscription too
      const db = KVDB.open(":memory:");
      dbs.push(db);
      {
        await using handle = await db.acquireLock("res:1", { ttlMs: 5000, autoHeartbeat: false });
        expect(handle).not.toBeNull();
        expect(await db.acquireLock("res:1", { waitTimeoutMs: 0 })).toBeNull();
      }
      const reacquired = await db.acquireLock("res:1", { waitTimeoutMs: 0, autoHeartbeat: false });
      expect(reacquired).not.toBeNull();
      await reacquired!.release();

      const ps = db.pubsub();
      let received = 0;
      {
        await using _sub = await ps.subscribe("updates", () => {
          received++;
        });
        await ps.publish("updates", { ok: true });
      }
      await ps.publish("updates", { ok: true });
      expect(received).toBe(1);
    });

    it("provides isKvdbError guard, detailCode discrimination, and onSlowQuery diagnostics", async () => {
      const notFound = new KvdbNotFoundError("Missing record");
      const conflict = new KvdbConflictError("Version conflict");
      const timeout = new KvdbTimeoutError("Pool timed out");

      expect(isKvdbError(notFound)).toBe(true);
      expect(isKvdbError(notFound, "QUERY")).toBe(true);
      expect(isKvdbError(notFound, "NOT_FOUND")).toBe(true);
      expect(isKvdbError(notFound, "CONFLICT")).toBe(false);
      expect(isKvdbError(conflict, "CONFLICT")).toBe(true);
      expect(isKvdbError(timeout, "CONNECTION")).toBe(true);
      expect(isKvdbError(timeout, "TIMEOUT")).toBe(true);
      expect(isKvdbError(new Error("plain"))).toBe(false);

      const slowEvents: SlowOperationInfo[] = [];
      const db = KVDB.open({
        driver: "sqlite",
        url: ":memory:",
        slowQueryMs: 0,
        onSlowQuery: (info) => slowEvents.push(info),
      });
      dbs.push(db);
      const t = db.table<{ n: number }>("orders");
      await t.set("o1", { n: 1 });
      await t.get("o1");
      await t.find({ where: { n: 1 } });

      expect(slowEvents.some((e) => e.operation === "set" && e.namespace === "orders")).toBe(true);
      expect(slowEvents.some((e) => e.operation === "get" && e.namespace === "orders")).toBe(true);
      expect(slowEvents.some((e) => e.operation === "find" && e.namespace === "orders")).toBe(true);
    });
  });

  describe("defineSchema & High-Level Table Primitives", () => {
    it("supports defineSchema + db.schemaTable with findOne, findOneRecord, getOrThrow, setIfAbsent, patch", async () => {
      const userSchema = defineSchema({
        keys: {
          email: { type: "string", index: { unique: true } },
          role: { type: "string", index: true },
          age: { type: "integer", nullable: true },
        },
      });

      const db = KVDB.open(":memory:");
      dbs.push(db);
      const users = db.schemaTable<{ name: string; visits?: number }>("users", userSchema);

      expect(await users.setIfAbsent("u1", { name: "Alice" }, { keys: { email: "a@x.com", role: "admin", age: 30 } })).toBe(true);
      expect(await users.setIfAbsent("u1", { name: "Mallory" }, { keys: { email: "a@x.com", role: "user" } })).toBe(false);

      const raceOutcomes = await Promise.all([
        users.setIfAbsent("u_race", { name: "W1" }, { keys: { email: "r1@x.com", role: "user" } }),
        users.setIfAbsent("u_race", { name: "W2" }, { keys: { email: "r2@x.com", role: "user" } }),
      ]);
      expect(raceOutcomes.filter(Boolean)).toHaveLength(1);

      await users.set("u2", { name: "Bob", visits: 1 }, { keys: { email: "b@x.com", role: "member", age: 25 } });

      const admin = await users.findOne({ where: { role: "admin" } });
      expect(admin?.key).toBe("u1");
      expect(admin?.value.name).toBe("Alice");

      const rec = await users.findOneRecord({ where: { email: "b@x.com" } });
      expect(rec?.columns.role).toBe("member");
      expect(rec?.value.visits).toBe(1);

      const patched = await users.patch("u2", { visits: 2 }, { keys: { role: "vip" } });
      expect(patched).toEqual({ name: "Bob", visits: 2 });
      expect((await users.getRecord("u2"))?.columns.role).toBe("vip");

      expect(await users.getOrThrow("u1")).toEqual({ name: "Alice" });
      await expect(users.getOrThrow("missing")).rejects.toThrow(KvdbNotFoundError);
    });

    it("deduplicates concurrent getOrSet via Singleflight and propagates factory failures cleanly", async () => {
      const db = KVDB.open(":memory:", { cache: { driver: "memory" } });
      dbs.push(db);
      const cfg = db.table<{ token: string }>("cfg");

      let factoryRuns = 0;
      const results = await Promise.all(
        Array.from({ length: 10 }, () =>
          cfg.getOrSet("api-key", async () => {
            factoryRuns++;
            await new Promise((r) => setTimeout(r, 25));
            return { token: `tok_${factoryRuns}` };
          }),
        ),
      );
      expect(factoryRuns).toBe(1);
      expect(results.every((r) => r.token === "tok_1")).toBe(true);

      // Failed factory does not poison future attempts
      let failAttempts = 0;
      await Promise.allSettled([
        cfg.getOrSet("flaky", async () => {
          failAttempts++;
          await new Promise((r) => setTimeout(r, 15));
          throw new Error("upstream down");
        }),
        cfg.getOrSet("flaky", async () => {
          failAttempts++;
          return { token: "unexpected" };
        }),
      ]);
      expect(failAttempts).toBe(1);

      const recovered = await cfg.getOrSet("flaky", async () => ({ token: "recovered" }));
      expect(recovered).toEqual({ token: "recovered" });
    });

    it("supports paginate, scan, keys, updateMany, updateWhere, deleteWhere, getBlobStream, and explain hints", async () => {
      const db = KVDB.open(":memory:");
      dbs.push(db);

      const items = db.table<{ group: string; score: number }>("items", { softDelete: true });
      await items.setMany(
        Array.from({ length: 15 }, (_, i) => ({
          key: `item:${String(i).padStart(2, "0")}`,
          value: { group: i % 2 === 0 ? "even" : "odd", score: i * 10 },
        })),
      );

      // paginate
      const page1 = await items.paginate({
        where: { group: "even" },
        sort: [{ path: "score", direction: "asc", type: "number" }],
        page: 1,
        pageSize: 3,
      });
      expect(page1.total).toBe(8);
      expect(page1.totalPages).toBe(3);
      expect(page1.hasNext).toBe(true);
      expect(page1.hasPrev).toBe(false);
      expect(page1.items).toHaveLength(3);

      const page3 = await items.paginate({
        where: { group: "even" },
        sort: [{ path: "score", direction: "asc", type: "number" }],
        page: 3,
        pageSize: 3,
      });
      expect(page3.items).toHaveLength(2);
      expect(page3.hasNext).toBe(false);
      expect(page3.hasPrev).toBe(true);

      // updateMany preserves order
      const updatedScores = await items.updateMany([
        { key: "item:00", patch: { score: 999 } },
        { key: "item:01", patch: (curr) => ({ ...curr, score: curr.score + 5 }) },
      ]);
      expect(updatedScores.map((v) => v.score)).toEqual([999, 15]);

      // updateWhere & deleteWhere
      const bumped = await items.updateWhere(
        { group: "odd" },
        (curr) => ({ ...curr, score: curr.score + 1 }),
        { batchSize: 2 },
      );
      expect(bumped).toBe(7);

      const softDeleted = await items.deleteWhere({ group: "odd" }, { batchSize: 3 });
      expect(softDeleted).toBe(7);
      expect(await items.count()).toBe(8);

      // hard deleteWhere removes tombstones
      const hardDeleted = await items.deleteWhere({ group: "odd" }, { hard: true });
      expect(hardDeleted).toBe(7);
      expect(await items.count({ includeDeleted: true })).toBe(8);

      // scan & keys on KV table (also respects prefix)
      const scannedKeys: string[] = [];
      for await (const k of items.keys("item:0")) {
        scannedKeys.push(k);
      }
      expect(scannedKeys).toEqual(["item:00", "item:02", "item:04", "item:06", "item:08"]);

      // SchemaTable scan + explain hints
      const docsSchema = defineSchema({
        keys: { category: { type: "string", index: true } },
      });
      const docs = db.schemaTable<{ category: string; body: string }>("docs", docsSchema);
      await docs.set("d1", { category: "news", body: "hello" }, { keys: { category: "news" } });

      const explained = await docs.explain({ where: { body: "hello" } });
      expect(explained.hints?.some((h) => h.includes("JSON payload"))).toBe(true);

      const schemaKeys: string[] = [];
      for await (const entry of docs.scan("d")) {
        schemaKeys.push(entry.key);
      }
      expect(schemaKeys).toEqual(["d1"]);

      // getBlobStream directly on Table
      const blobs = db.table<any>("files");
      await blobs.putBlob("greeting.bin", Buffer.from("hello stream world"), { chunkSize: 5 });
      const chunks: Buffer[] = [];
      for await (const chunk of blobs.getBlobStream("greeting.bin")) {
        chunks.push(chunk);
      }
      expect(Buffer.concat(chunks).toString("utf8")).toBe("hello stream world");
    });
  });
});
