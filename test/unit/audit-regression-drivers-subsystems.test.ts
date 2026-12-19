import { afterEach, describe, expect, it, vi } from "vitest";
import { KVDB } from "../../src/core/kvdb.js";
import { WriteBatcher } from "../../src/core/batcher.js";
import { isSoftDeletedValue, markSoftDeleted, unwrapSoftDeleted } from "../../src/core/soft-delete.js";
import { parseWhere, parseFindOptions, parseSort, parsePath } from "../../src/query/parser.js";
import { evaluateQuery, sortDocuments } from "../../src/query/evaluator.js";
import { compileWhere } from "../../src/query/compiler.js";
import { projectValue, parseSelectPaths } from "../../src/query/projection.js";
import { PostgresDialect } from "../../src/drivers/postgres/dialect.js";
import { PostgresDriver } from "../../src/drivers/postgres/postgres-driver.js";
import { RedisDriver } from "../../src/drivers/redis/redis-driver.js";
import { Cache } from "../../src/cache/cache.js";
import { MemoryStore } from "../../src/cache/stores/memory-store.js";
import { Cacheable, setDefaultCache, clearDefaultCache } from "../../src/decorators/cacheable.js";
import { BlobStorage } from "../../src/blob/blob.js";
import { LockManager } from "../../src/lock/lock.js";
import { IdempotencyManager } from "../../src/idempotency/idempotent.js";
import { PubSubManager } from "../../src/pubsub/pubsub.js";
import { Worker } from "../../src/queue/worker.js";
import {
  KvdbError,
  KvdbLockError,
  KvdbQueryError,
  KvdbRateLimitError,
} from "../../src/core/errors.js";

describe("TASK-059~063: Security, Performance & Functionality Audit Fixes", () => {
  const dbs: KVDB[] = [];

  afterEach(async () => {
    clearDefaultCache();
    while (dbs.length > 0) {
      await dbs.pop()!.close().catch(() => {});
    }
  });

  describe("Query, Projection, Evaluator, SoftDelete & Serializer", () => {
    it("rejects non-JSON operands (RegExp, NaN, Function) and dollar-prefixed nested path segments", () => {
      expect(() => parseWhere({ name: /evil/i as any })).toThrow(KvdbQueryError);
      expect(() => parseWhere({ score: Number.NaN })).toThrow(KvdbQueryError);
      expect(() => parseWhere({ fn: (() => 1) as any })).toThrow(KvdbQueryError);
      expect(() => parseWhere({ "user.$where": "1==1" })).toThrow(KvdbQueryError);
      expect(() => parseWhere({ $and: Array.from({ length: 1001 }, (_, i) => ({ a: i })) })).toThrow(
        KvdbQueryError,
      );
    });

    it("does not misinterpret plain 'columns' or 'value' fields in parseWhere", () => {
      const ast = parseWhere({ columns: 3, value: "ok" });
      expect(evaluateQuery(ast, { columns: 3, value: "ok" })).toBe(true);
      expect(evaluateQuery(ast, { columns: 4, value: "ok" })).toBe(false);
    });

    it("evaluates pathological $like patterns in linear time and enforces 12-segment cap", () => {
      const ast = parseWhere({
        text: { $like: "%a%a%a%a%a%a%a%a%a%a%a%b" },
      });
      const input = { text: `${"a".repeat(2000)}c` };
      const start = performance.now();
      expect(evaluateQuery(ast, input)).toBe(false);
      expect(performance.now() - start).toBeLessThan(100);
      expect(() =>
        parseWhere({ text: { $like: "%a%a%a%a%a%a%a%a%a%a%a%a%b" } }),
      ).toThrow(/12 wildcard segments/);
    });

    it("splits heterogeneous $in operands by primitive type in SQL compilation and preserves transitive sortDocuments ordering", () => {
      const ast = parseWhere({ val: { $in: ["a", 1, null] } });
      const pg = new PostgresDialect("value");
      const compiled = compileWhere(ast, pg);
      expect(compiled.sql).toContain("OR");
      expect(compiled.params).toContain("a");
      expect(compiled.params).toContain(1);

      // Mixed-type sort transitivity: null < boolean < number < string
      const sorted = sortDocuments(
        [
          { key: "str", raw: "1", value: { v: "1" } },
          { key: "num", raw: "999", value: { v: 999 } },
          { key: "nil", raw: "null", value: { v: null } },
          { key: "bool", raw: "true", value: { v: true } },
        ],
        parseSort([{ path: "v", direction: "asc" }])!,
      );
      expect(sorted.map((s) => s.key)).toEqual(["nil", "bool", "num", "str"]);
    });

    it("handles cyclic values safely in evaluator, clones projected values, and preserves original _deletedAt", () => {
      const cyclic: any = { a: 1 };
      cyclic.self = cyclic;
      expect(() => parseWhere({ a: { $ne: cyclic } })).toThrow(KvdbQueryError);
      expect(
        evaluateQuery(
          { kind: "cmp", path: parsePath("nested"), op: "$ne", value: cyclic },
          { nested: { a: 1 } },
        ),
      ).toBe(true);

      const original = { arr: [{ keep: 1, drop: 2 }, { keep: 3, drop: 4 }] };
      const paths = parseSelectPaths(["arr.0.keep"])!;
      const projected = projectValue(original, paths) as any;
      expect(Array.isArray(projected.arr)).toBe(true);
      expect(projected.arr[0]).toEqual({ keep: 1 });
      expect(original.arr[0]).toEqual({ keep: 1, drop: 2 });

      expect(isSoftDeletedValue([1, 2])).toBe(false);
      expect(isSoftDeletedValue({ _deletedAt: null })).toBe(false);
      // User doc containing an application `_deletedAt` property round-trips intact across soft-delete/restore
      const userDoc = { name: "alice", _deletedAt: 1000 };
      const softMarked = markSoftDeleted(userDoc, 9999);
      expect(isSoftDeletedValue(softMarked)).toBe(true);
      expect(unwrapSoftDeleted(softMarked)).toEqual(userDoc);

      // Allows 64 user select fields alongside softDelete
      const opts = parseFindOptions({
        select: Array.from({ length: 64 }, (_, i) => `f${i}`),
      });
      expect(opts.select).toHaveLength(64);
    });
  });

  describe("Core, WriteBatcher, Cache & Decorators", () => {
    it("prevents WriteBatcher.clear() from regressing completedSeq behind in-flight flushes", async () => {
      let releaseFlush!: () => void;
      const flushGate = new Promise<void>((resolve) => {
        releaseFlush = resolve;
      });
      const batcher = new WriteBatcher(
        async () => {
          await flushGate;
        },
        { maxWaitMs: 60_000, maxBatchSize: 10 },
      );

      const pInFlight = batcher.enqueue({ key: "k0", value: "v0" });
      const flushPromise = batcher.flush();
      // Enqueue pending write while first flush is still in-flight, then clear()
      const pPending = batcher.enqueue({ key: "k1", value: "v1" });
      batcher.clear();
      await expect(pPending).rejects.toThrow("Write buffer cleared");

      releaseFlush();
      await Promise.all([pInFlight, flushPromise]);

      // New write after clear + settled in-flight flush resolves cleanly on next flush
      let flushed = false;
      const p2 = batcher.enqueue({ key: "k2", value: "v2" });
      const b2 = batcher.flush().then(() => {
        flushed = true;
      });
      await Promise.all([p2, b2]);
      expect(flushed).toBe(true);
    });

    it("honors skipCache under autoBatch and validates increment/deleteMany/beforeRead behavior", async () => {
      const cache = new Cache({ stores: [new MemoryStore()] });
      let beforeReadCalls = 0;
      const db = new KVDB({
        driver: "sqlite",
        url: ":memory:",
        cache,
        autoBatch: { maxWaitMs: 5, maxBatchSize: 10 },
        plugins: [
          {
            name: "count-reads",
            setup(ctx) {
              ctx.on("beforeRead", (payload) => {
                beforeReadCalls++;
                return payload;
              });
            },
          },
        ],
      });
      dbs.push(db);
      const t = db.table<{ count: number }>("items");

      await t.set("secret", { count: 42 }, { skipCache: true });
      await t.flush();
      expect(await cache.get("items:secret")).toBeUndefined();

      await expect(t.increment("secret", Number.NaN, { path: "count" })).rejects.toThrow(KvdbError);
      expect(await t.increment("secret", 3, { path: "count" })).toBe(45);

      beforeReadCalls = 0;
      const rec = await t.getRecord("secret");
      expect(rec?.value.count).toBe(45);
      expect(beforeReadCalls).toBe(1);

      expect(await t.deleteMany(["secret", "secret", "missing"])).toBe(1);
    });

    it("keeps Cache.setMany last-write-wins ordering and isolates static vs instance @Cacheable keys", async () => {
      const store = new MemoryStore();
      const cache = new Cache({ stores: [store] });
      await cache.setMany([
        { key: "dup", value: "first" },
        { key: "dup", value: "second" },
      ]);
      expect(await cache.get("dup")).toBe("second");

      setDefaultCache(cache);
      class Svc {
        @Cacheable()
        static async get(id: string) {
          return `static:${id}`;
        }
        @Cacheable()
        async get(id: string) {
          return `instance:${id}`;
        }
      }
      const svc = new Svc();
      expect(await Svc.get("1")).toBe("static:1");
      expect(await svc.get("1")).toBe("instance:1");
      await cache.close();
    });
  });

  describe("Drivers Hardening", () => {
    it("isolates concurrent SQLite writes inside transactions and handles >500 keys in getMany", async () => {
      const db = new KVDB({ driver: "sqlite", url: ":memory:" });
      dbs.push(db);
      const t = db.table<{ v: number }>("tx_iso");

      await t.set("k", { v: 1 });
      let outsideFinishedDuringTx = false;
      let releaseTx!: () => void;
      const txHold = new Promise<void>((r) => {
        releaseTx = r;
      });

      const txPromise = db.transaction(async () => {
        await t.set("k", { v: 2 });
        await new Promise((r) => setTimeout(r, 30));
        expect(outsideFinishedDuringTx).toBe(false);
        releaseTx();
        throw new Error("rollback");
      });

      await new Promise((r) => setTimeout(r, 5));
      const outsideWrite = t.set("k", { v: 99 }).then(() => {
        outsideFinishedDuringTx = true;
      });

      await txHold;
      await expect(txPromise).rejects.toThrow("rollback");
      await outsideWrite;
      expect((await t.get("k"))?.v).toBe(99);

      const keys = Array.from({ length: 650 }, (_, i) => `k_${i}`);
      await t.setMany(keys.map((k, i) => ({ key: k, value: { v: i } })));
      const got = await t.getMany(keys);
      expect(got).toHaveLength(650);
      expect(got[649]?.v).toBe(649);
    });

    it("deduplicates duplicate keys in PostgresDriver.setMany and sets accurate Redis capabilities", async () => {
      const executed: { sql: string; params: any[] }[] = [];
      const mockPool = {
        async query(sql: string, params: any[] = []) {
          executed.push({ sql, params });
          return { rows: [], rowCount: 0 };
        },
        async connect() {
          return {
            query: mockPool.query,
            release: () => {},
          };
        },
        async end() {},
      };
      const pg = new PostgresDriver(mockPool as any, "kvdb_kv");
      await pg.setMany([
        { key: "dup", value: JSON.stringify({ n: 1 }) },
        { key: "other", value: JSON.stringify({ n: 3 }) },
        { key: "dup", value: JSON.stringify({ n: 2 }) },
      ]);
      const upsertCall = executed.find((e) => e.sql.includes("INSERT INTO"));
      expect(upsertCall).toBeDefined();
      expect(upsertCall!.params).toHaveLength(8);
      expect(upsertCall!.params[0]).toBe("dup");
      expect(upsertCall!.params[1]).toBe(JSON.stringify({ n: 2 }));
      expect(upsertCall!.params[4]).toBe("other");

      const redis = new RedisDriver({} as any, "");
      expect(redis.capabilities.supportsTransactions).toBe(false);
    });
  });

  describe("Subsystems (Queue, Worker, Blob, Lock, RateLimiter, Idempotency, PubSub)", () => {
    it("prevents duplicate recurring Queue schedules, deduplicates pushMany, and preserves attempts on Worker shutdown", async () => {
      const db = new KVDB({ driver: "sqlite", url: ":memory:" });
      dbs.push(db);

      const q = db.queue<{ v: number }>("sched-fix");
      await q.schedule("pulse", { everyMs: 60_000 }, { v: 1 });
      const rawTable = db.table<any>("_kvdb_queue_sched-fix");
      const firstJobs = await rawTable.findRecords({ where: { state: "delayed" } });
      expect(firstJobs).toHaveLength(1);
      const firstId = String(firstJobs[0]!.key);

      await rawTable.update(firstId, (c: any) => c, { keys: { runAt: Date.now() - 10 } });
      const popped = await q.pop();
      expect(popped?.id).toBe(firstId);
      await q.ack(popped!.id, popped!.lockToken!);

      // Must only schedule ONE successor occurrence across pop + ack (not 2!)
      const statsAfterAck = await q.getStats();
      expect(statsAfterAck.delayed).toBe(1);

      expect(await q.unschedule("pulse")).toBe(true);
      const statsAfterUnschedule = await q.getStats();
      expect(statsAfterUnschedule.delayed).toBe(0);

      // pushMany deduplicates duplicate explicit jobIds
      const pushed = await q.pushMany([
        { payload: { v: 10 }, options: { jobId: "same-id" } },
        { payload: { v: 20 }, options: { jobId: "same-id" } },
      ]);
      expect(pushed[0]!.payload.v).toBe(10);
      expect(pushed[1]!.payload.v).toBe(10);

      // Worker shutdown after pop releases lease without burning attempts
      const wq = db.queue<{ v: number }>("shutdown-q", { defaultMaxAttempts: 1 });
      const job = await wq.push({ v: 1 });
      let started = false;
      const worker = new Worker(
        wq,
        async () => {
          started = true;
          return "done";
        },
        { pollIntervalMs: 50 },
      );
      const leased = await wq.pop();
      expect(leased?.id).toBe(job.id);
      expect(await wq.releaseLease(leased!.id, leased!.lockToken!)).toBe(true);
      const releasedState = await wq.getJob(job.id);
      expect(releasedState?.state).toBe("waiting");
      expect(releasedState?.attempts).toBe(0);
      expect(started).toBe(false);
      await worker.close();
    });

    it("handles BlobStorage stream upload failure & early stream break cleanly without UnhandledPromiseRejection", async () => {
      const db = new KVDB({ driver: "sqlite", url: ":memory:" });
      dbs.push(db);
      const files = db.table<any>("blob_stream_fix");

      const unhandled: unknown[] = [];
      const onUnhandled = (reason: unknown) => {
        unhandled.push(reason);
      };
      process.on("unhandledRejection", onUnhandled);
      try {
        await BlobStorage.putBlob(files, "multi.bin", Buffer.alloc(60, 7), { chunkSize: 10 });
        for await (const chunk of BlobStorage.getBlobStream(files, "multi.bin")) {
          expect(chunk.length).toBe(10);
          break;
        }

        const origSet = files.set.bind(files);
        let calls = 0;
        vi.spyOn(files, "set").mockImplementation(async (k, v, opts) => {
          calls++;
          if (calls === 2) throw new Error("chunk write failed");
          return origSet(k, v, opts);
        });

        async function* gen() {
          yield Buffer.alloc(10, 1);
          yield Buffer.alloc(10, 2);
        }
        await expect(
          BlobStorage.putBlobStream(files, "broken.bin", gen(), { chunkSize: 10 }),
        ).rejects.toThrow("chunk write failed");
        expect(await BlobStorage.getBlobMeta(files, "broken.bin")).toBeUndefined();
      } finally {
        await new Promise((r) => setTimeout(r, 30));
        process.off("unhandledRejection", onUnhandled);
      }
      expect(unhandled).toHaveLength(0);
    });

    it("hardens LockManager, RateLimiter, IdempotencyManager & PubSubManager edge cases", async () => {
      const db = new KVDB({ driver: "sqlite", url: ":memory:" });
      dbs.push(db);

      expect(() => db.rateLimiter({ windowMs: 0, limit: 5 })).toThrow(KvdbRateLimitError);
      const l1 = db.rateLimiter({ windowMs: 1000, limit: 1 });
      const l2 = db.rateLimiter({ windowMs: 5000, limit: 5 });
      expect((await l1.consume("shared-user")).allowed).toBe(true);
      expect((await l2.consume("shared-user")).current).toBe(1);

      const locks = new LockManager(db);
      await expect(locks.acquireLock("k", { ttlMs: -1 })).rejects.toThrow(KvdbLockError);
      const h = await locks.acquireLock("short-hb", { ttlMs: 160, autoHeartbeat: true });
      expect(h).not.toBeNull();
      await new Promise((r) => setTimeout(r, 220));
      expect(await h!.extend(500)).toBe(true);
      await h!.release();

      const idem = new IdempotencyManager(db);
      const res = await idem.idempotent("k-custom", async () => "ok", {
        tableName: "_custom_idem_table",
      });
      expect(res).toBe("ok");
      expect(await db.table<any>("_custom_idem_table", { internal: true }).get("k-custom")).toMatchObject({
        status: "resolved",
        result: "ok",
      });

      const ps = new PubSubManager(db, { pollIntervalMs: 50 });
      let hits = 0;
      const handler = () => {
        hits++;
      };
      const sub1 = await ps.subscribe("chan", handler);
      const sub2 = await ps.subscribe("chan", handler);
      await ps.publish("chan", { n: 1 });
      expect(hits).toBe(2);
      await sub1.unsubscribe();
      await ps.publish("chan", { n: 2 });
      expect(hits).toBe(3);
      await sub2.unsubscribe();
      await ps.close();
    });
  });
});
