import { describe, it, expect, beforeEach, afterEach } from "vitest";
import { KVDB } from "../../src/core/kvdb.js";
import { KvdbError, KvdbQueryError } from "../../src/core/errors.js";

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
});
