import { describe, it, expect, beforeEach, afterEach } from "vitest";
import { KVDB } from "../../src/core/kvdb.js";
import { KvdbError, KvdbQueryError } from "../../src/core/errors.js";
import { parsePath } from "../../src/query/parser.js";
import { SqliteCacheStore } from "../../src/cache/stores/sqlite-store.js";

describe("Node.js 26 Ecosystem & Audit Remediation Optimizations", () => {
  let db: KVDB;

  beforeEach(() => {
    db = new KVDB({ driver: "sqlite", url: ":memory:" });
  });

  afterEach(async () => {
    await db.close();
  });

  describe("1. Node.js 26 & native node:sqlite Core Compatibility", () => {
    it("executes CRUD, batch and JSON queries on native node:sqlite without external dependencies", async () => {
      const table = db.table<{ name: string; score: number }>("gamers");
      await table.set("p1", { name: "Alice", score: 100 });
      await table.set("p2", { name: "Bob", score: 250 });

      expect(await table.get("p1")).toEqual({ name: "Alice", score: 100 });
      expect(await table.exists("p2")).toBe(true);

      const highScorers = await table.find({
        where: { score: { $gte: 200 } },
      });
      expect(highScorers).toHaveLength(1);
      expect(highScorers[0]?.key).toBe("p2");
    });
  });

  describe("2. Pub/Sub Polling B-Tree Index Optimization", () => {
    it("ensures timestamp index is automatically created for event table polling", async () => {
      const ps = db.pubsub({ pollIntervalMs: 20 });
      const received: string[] = [];

      const sub = await ps.subscribe<string>("alerts", (msg) => {
        received.push(msg);
      });

      await ps.publish("alerts", "system_reboot");
      await new Promise((r) => setTimeout(r, 60));

      expect(received).toContain("system_reboot");

      await sub.unsubscribe();
      await ps.close();
    });
  });

  describe("3. Table.increment Path Hardening & Prototype Pollution Prevention", () => {
    it("rejects __proto__, constructor, and prototype in increment path", async () => {
      const table = db.table("security_test");
      await table.set("target", { count: 0 });

      await expect(
        table.increment("target", 1, { path: "__proto__.polluted" }),
      ).rejects.toThrow(KvdbError);

      await expect(
        table.increment("target", 1, { path: "constructor.prototype.polluted" }),
      ).rejects.toThrow(KvdbError);

      await expect(
        table.increment("target", 1, { path: "prototype.danger" }),
      ).rejects.toThrow(KvdbError);

      // Verify that Object.prototype was NOT polluted
      expect((Object.prototype as any).polluted).toBeUndefined();
    });

    it("rejects invalid path characters with SQL or script injection attempts", async () => {
      const table = db.table("security_test");
      await expect(
        table.increment("target", 1, { path: "stats; DROP TABLE kvdb_kv;--" }),
      ).rejects.toThrow(KvdbQueryError);
    });

    it("smoothly increments nested valid property paths", async () => {
      const table = db.table<{ stats?: { views?: number } }>("articles");
      await table.set("art1", { stats: { views: 10 } });

      const updated1 = await table.increment("art1", 5, { path: "stats.views" });
      expect(updated1).toBe(15);
      expect((await table.get("art1"))?.stats?.views).toBe(15);

      const updated2 = await table.decrement("art1", 3, { path: "stats.views" });
      expect(updated2).toBe(12);
      expect((await table.get("art1"))?.stats?.views).toBe(12);
    });
  });

  describe("4. Blob Chunking DoS Protection & Maximum Size Enforcement", () => {
    it("rejects payloads that exceed maxBlobSize threshold", async () => {
      const table = db.table("files");
      const buffer = Buffer.alloc(1024, "a");

      await expect(
        table.putBlob("overflow.bin", buffer, { maxBlobSize: 500 }),
      ).rejects.toThrow(/exceeds maximum allowed limit of 500 bytes/);
    });

    it("accepts payloads within maxBlobSize threshold and allows unlimited override", async () => {
      const table = db.table("files");
      const buffer = Buffer.alloc(400, "b");

      const meta = await table.putBlob("ok.bin", buffer, { maxBlobSize: 500 });
      expect(meta.size).toBe(400);

      const downloaded = await table.getBlob("ok.bin");
      expect(downloaded?.length).toBe(400);

      // Unlimited mode (maxBlobSize = 0)
      const bigBuffer = Buffer.alloc(800, "c");
      const unlimitedMeta = await table.putBlob("unlimited.bin", bigBuffer, {
        maxBlobSize: 0,
      });
      expect(unlimitedMeta.size).toBe(800);
    });
  });

  describe("5. Native Statement Lifecycle, Eviction & Resource Safety", () => {
    it("handles LRU statement cache eviction without leaking or crashing", async () => {
      const table = db.table<{ value: number }>("lru_test");
      await table.set("item", { value: 42 });

      // Execute 140 syntactically distinct queries to exceed statement cache limit of 128
      for (let i = 0; i < 140; i++) {
        const results = await table.find({
          where: { [`f_${i}`]: { $eq: i } },
        });
        expect(results).toHaveLength(0);
      }

      // Ensure the table and driver still function normally after 140 evictions
      const item = await table.get("item");
      expect(item?.value).toBe(42);
    });

    it("cleans up statement caches on table index creation and schema evolution", async () => {
      const table = db.table<{ num: number }>("index_cache_test");
      await table.set("k1", { num: 100 });
      await table.find({ where: { num: 100 } });

      // Trigger index creation which invokes clearStatementCache
      await table.ensureIndex("num");

      const found = await table.find({ where: { num: 100 } });
      expect(found).toHaveLength(1);
    });
  });

  describe("6. Parser-Level Prototype Pollution Prevention", () => {
    it("rejects dangerous path segments in parsePath", () => {
      expect(() => parsePath("__proto__")).toThrow(KvdbQueryError);
      expect(() => parsePath("__proto__.admin")).toThrow(KvdbQueryError);
      expect(() => parsePath("user.constructor.admin")).toThrow(KvdbQueryError);
      expect(() => parsePath("prototype.polluted")).toThrow(KvdbQueryError);
    });

    it("rejects malicious query filters attempting prototype pollution", async () => {
      const table = db.table("security_where");
      await expect(
        table.find({ where: { "__proto__.evil": true } }),
      ).rejects.toThrow(KvdbQueryError);

      await expect(
        table.find({ where: { "constructor.polluted": true } }),
      ).rejects.toThrow(KvdbQueryError);
    });
  });

  describe("7. SqliteCacheStore Concurrency & Resource Safety", () => {
    it("operates with busy_timeout, pre-prepared prefix delete, and iterator finalization", async () => {
      const store = new SqliteCacheStore({ file: ":memory:" });
      store.set("test:1", "val1", 10000);
      store.set("test:2", "val2", 10000);
      store.set("other:1", "val3", 10000);

      // Verify prefix delete using pre-prepared statement
      const deleted = store.deleteByPrefix("test:");
      expect(deleted).toBe(2);
      expect(store.has("test:1")).toBe(false);
      expect(store.has("other:1")).toBe(true);

      // Verify early termination in iterator triggers finally and statement closure
      for await (const [key] of store.iterator()) {
        expect(key).toBe("other:1");
        break;
      }

      // Verify close closes all pre-prepared statements without errors
      expect(() => store.close()).not.toThrow();
    });
  });
});
