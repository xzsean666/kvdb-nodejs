import { describe, expect, it, vi } from "vitest";
import {
  Cache,
  CacheClear,
  Cacheable,
  KVDB,
  KvdbConfigError,
  KvdbConnectionError,
  KvdbQueryError,
  MemoryStore,
  defineSchema,
  isWriteContentionError,
  setDefaultCache,
} from "../../src/index.js";
import { parsePath, parseWhere } from "../../src/query/parser.js";
import { projectValue } from "../../src/query/projection.js";
import { BlobStorage } from "../../src/blob/blob.js";
import { RedisDriver } from "../../src/drivers/redis/redis-driver.js";

describe("Comprehensive Audit Fixes", () => {
  it("recognizes contention errors structurally across drivers", () => {
    expect(
      isWriteContentionError(
        new KvdbConnectionError("busy", { detailCode: "WRITE_CONTENTION" }),
      ),
    ).toBe(true);
    expect(
      isWriteContentionError(
        new KvdbConnectionError("update(k) exceeded 25 insert contention retries"),
      ),
    ).toBe(true);
    expect(isWriteContentionError({ code: "ER_DUP_ENTRY", errno: 1062 })).toBe(true);
    expect(isWriteContentionError({ code: "ER_LOCK_DEADLOCK", errno: 1213 })).toBe(true);
    expect(isWriteContentionError({ code: "40001" })).toBe(true);
    expect(isWriteContentionError({ code: 11000 })).toBe(true);
    expect(isWriteContentionError(new Error("unrelated"))).toBe(false);
  });

  it("supports 3-level nested transactions on SQLite without deadlocking and isolates rollbacks", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const t = db.table<{ n: number }>("nested_tx");

    await db.transaction(async () => {
      await t.set("a", { n: 1 });
      await db.transaction(async () => {
        await t.set("b", { n: 2 });
        await expect(
          db.transaction(async () => {
            await t.set("c", { n: 3 });
            throw new Error("rollback inner");
          }),
        ).rejects.toThrow("rollback inner");
        expect(await t.get("c")).toBeUndefined();
      });
    });

    expect(await t.get("a")).toEqual({ n: 1 });
    expect(await t.get("b")).toEqual({ n: 2 });
    expect(await t.get("c")).toBeUndefined();
  });

  it("defers afterWrite hooks until transaction commit and drops rolled-back savepoint hooks", async () => {
    const writtenKeys: string[] = [];
    await using db = KVDB.open(":memory:", {
      autoBatch: false,
      plugins: [
        {
          name: "tx-hook-check",
          setup: (ctx) => {
            ctx.on("afterWrite", (payload) => {
              writtenKeys.push(payload.key);
              return payload;
            });
          },
        },
      ],
    });
    const t = db.table<{ ok: boolean }>("hook_tx");

    await db.transaction(async () => {
      await t.set("committed", { ok: true });
      await expect(
        db.transaction(async () => {
          await t.set("rolled_back", { ok: false });
          throw new Error("abort savepoint");
        }),
      ).rejects.toThrow("abort savepoint");
      expect(writtenKeys).toEqual([]);
    });

    expect(writtenKeys).toEqual(["committed"]);
  });

  it("preserves secondary keys when autoBatch coalesces set(with keys) then set(without keys)", async () => {
    await using db = KVDB.open(":memory:", {
      autoBatch: { maxBatchSize: 10, maxWaitMs: 500 },
    });
    const schema = defineSchema({
      keys: {
        email: { type: "string", nullable: true, index: true },
      },
    });
    const users = db.schemaTable<{ name: string; email?: string }>("users_batch", schema, {
      cache: new Cache({ stores: [new MemoryStore()] }),
    });

    await Promise.all([
      users.set("u1", { name: "Ann" }, { keys: { email: "ann@example.com" } }),
      users.set("u1", { name: "Ann v2" }, { skipCache: true }),
    ]);
    await users.flush();

    const rec = await users.getRecord("u1");
    expect(rec?.value).toEqual({ name: "Ann v2" });
    expect(rec?.keys.email).toBe("ann@example.com");
  });

  it("prevents SQL string queries from matching numeric JSON values", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const t = db.table<{ code: number | string }>("type_guard");
    await t.set("num", { code: 1 });
    await t.set("str", { code: "1" });

    const matches = await t.find({ where: { code: "1" } });
    expect(matches.map((m) => m.key)).toEqual(["str"]);

    const inMatches = await t.find({ where: { code: { $in: ["1", "2"] } } });
    expect(inMatches.map((m) => m.key)).toEqual(["str"]);
  });

  it("enforces path bounds, Date hints, and nested array projection", () => {
    expect(() => parseWhere({ ["a.".repeat(35) + "x"]: 1 })).toThrow(KvdbQueryError);
    expect(() => parseWhere({ createdAt: new Date() })).toThrow(/toISOString|Date/i);
    expect(projectValue({ matrix: [[10, 20], [30, 40]] }, [parsePath("matrix.0.1")])).toEqual({
      matrix: [[undefined, 20]],
    });
  });

  it("validates MemoryStore max and handles Cache multi-tier close safely", async () => {
    expect(() => new MemoryStore({ max: 0 })).toThrow(KvdbConfigError);
    expect(() => new MemoryStore({ max: Number.NaN })).toThrow(KvdbConfigError);

    const closedSecond = vi.fn();
    const s1 = {
      get: async () => undefined,
      set: async () => {},
      delete: async () => false,
      has: async () => false,
      clear: async () => {},
      close: () => {
        throw new Error("boom");
      },
    };
    const s2 = {
      get: async () => undefined,
      set: async () => {},
      delete: async () => false,
      has: async () => false,
      clear: async () => {},
      close: async () => {
        closedSecond();
      },
    };
    const cache = new Cache({ stores: [s1, s2] });
    await expect(cache.close()).rejects.toThrow("boom");
    expect(closedSecond).toHaveBeenCalledTimes(1);
  });

  it("computes @CacheClear key before mutation and rejects legacy decorators", async () => {
    const cache = new Cache({ stores: [new MemoryStore()] });
    setDefaultCache(cache);
    await cache.set("item:1", { name: "old" });

    class Svc {
      @CacheClear({ cacheKey: (args) => `item:${(args[0] as { id: number }).id}` })
      async mutate(obj: { id: number }) {
        obj.id = 999;
      }

      @Cacheable({ ttlMs: 1000 })
      async compute(_arg: unknown) {
        return "ok";
      }
    }

    const svc = new Svc();
    await svc.mutate({ id: 1 });
    expect(await cache.get("item:1")).toBeUndefined();
    await expect(svc.compute(new Map([["a", 1]]))).rejects.toThrow(KvdbConfigError);

    expect(() => {
      const dec = Cacheable({ ttlMs: 1000 }) as unknown as (
        target: unknown,
        key: string,
      ) => unknown;
      dec({}, "legacyMethod");
    }).toThrow(KvdbConfigError);
  });

  it("does not delete committed blob chunks when getBlobMeta fails transiently", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const table = db.table("blobs");
    const payload = Buffer.from("hello world");

    const origSet = table.set.bind(table);
    let failMeta = false;
    vi.spyOn(table, "set").mockImplementation(async (k, v, opts) => {
      await origSet(k, v, opts);
      if (String(k).endsWith(":meta") && failMeta) {
        failMeta = false;
        throw new Error("simulated network timeout after commit");
      }
    });

    const origGet = table.get.bind(table);
    let metaReads = 0;
    vi.spyOn(table, "get").mockImplementation(async (k) => {
      if (String(k).endsWith(":meta")) {
        metaReads += 1;
        if (metaReads === 2) {
          throw new Error("transient meta read failure");
        }
      }
      return origGet(k);
    });

    failMeta = true;
    await expect(BlobStorage.putBlob(table, "doc1", payload)).rejects.toThrow(
      "simulated network timeout after commit",
    );

    // Chunks must remain intact and readable since meta committed before timeout
    expect(await BlobStorage.getBlob(table, "doc1")).toEqual(payload);
    await expect(
      BlobStorage.putBlob(table, "doc2", payload, { ttlMs: Number.POSITIVE_INFINITY }),
    ).rejects.toThrow();
  });

  it("guards Redis clear() when prefix is empty and allowFlushDbWithoutPrefix is false", async () => {
    const mockClient = {
      scan: vi.fn(),
      del: vi.fn(),
      quit: vi.fn().mockResolvedValue("OK"),
    };
    const driver = new RedisDriver(
      mockClient as unknown as ConstructorParameters<typeof RedisDriver>[0],
      "",
      false,
      false,
    );
    await expect(driver.clear()).rejects.toThrow(KvdbConfigError);
    expect(mockClient.scan).not.toHaveBeenCalled();
  });

  it("handles Keyv ttl=0 (persist) and negative ttl (delete)", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const adapter = db.table<string>("keyv_ttl").asKeyv();
    await adapter.set("k", "persist", 0);
    expect(await adapter.get("k")).toBe("persist");
    await adapter.set("k", "gone", -5);
    expect(await adapter.get("k")).toBeUndefined();
  });

  it("defaults autoBatch to ON and supports per-table opt-out for immediate durable writes", async () => {
    await using db = KVDB.open(":memory:");
    const logs = db.table<{ msg: string }>("logs_batched");
    const pending = logs.set("l1", { msg: "hi" });
    expect(logs.pendingBatchCount).toBe(1);
    await pending;
    expect(logs.pendingBatchCount).toBe(0);

    const orders = db.table<{ total: number }>("orders_durable", { autoBatch: false });
    await orders.set("o1", { total: 100 });
    expect(orders.pendingBatchCount).toBe(0);
    expect(await orders.get("o1")).toEqual({ total: 100 });
  });

  it("surfaces flush failures during KVDB.close() instead of swallowing data loss", async () => {
    const db = KVDB.open(":memory:", {
      autoBatch: { maxBatchSize: 10, maxWaitMs: 5000 },
    });
    const t = db.table<{ bad: number }>("flush_fail");
    const seedWrite = t.set("seed", { bad: 0 });
    await t.flush();
    await seedWrite;

    const driver = await (db as unknown as { getDriver: () => Promise<{ setMany?: unknown; set: unknown }> }).getDriver();
    vi.spyOn(driver as { setMany: () => Promise<void> }, "setMany").mockRejectedValue(
      new Error("disk full"),
    );

    const pending = t.set("o2", { bad: 1 });
    const pendingSettled = pending.catch((err) => err);
    await expect(db.close()).rejects.toThrow("disk full");
    expect(await pendingSettled).toBeInstanceOf(Error);
  });

  it("rejects non-JSON built-ins instead of silently corrupting them to {}", async () => {
    await using db = KVDB.open(":memory:");
    const t = db.table<unknown>("safe_json");
    await expect(t.set("s", new Set([1, 2]))).rejects.toThrow(/Set is not JSON-serializable/);
    await expect(t.set("m", new Map([["a", 1]]))).rejects.toThrow(/Map is not JSON-serializable/);
    await expect(t.set("r", /abc/i)).rejects.toThrow(/RegExp is not JSON-serializable/);
    await expect(t.set("e", new Error("boom"))).rejects.toThrow(/Error is not JSON-serializable/);
    await expect(t.set("u", new Uint8Array([1, 2]))).rejects.toThrow(/Uint8Array is not JSON-serializable/);

    // Date and Buffer still serialize via toJSON(), and toJSON()=>undefined omits properties
    await t.set("ok", {
      when: new Date("2026-01-01T00:00:00.000Z"),
      skip: { toJSON: () => undefined },
      arr: [{ toJSON: () => undefined }, 1],
    });
    expect(await t.get("ok")).toEqual({
      when: "2026-01-01T00:00:00.000Z",
      arr: [null, 1],
    });
  });

  it("rejects getOrSet factory returning undefined", async () => {
    await using db = KVDB.open(":memory:");
    const t = db.table<unknown>("safe_get_or_set");
    await expect(t.getOrSet("k", () => undefined)).rejects.toThrow(/returned undefined/);
  });

  it("rejects set(key, undefined) and SQL $eq with object operands (v2.0)", async () => {
    await using db = KVDB.open(":memory:");
    const t = db.table<unknown>("v2_strict");
    await expect(t.set("k", undefined)).rejects.toThrow(/Use table\.delete/);
    await expect(t.find({ where: { meta: { $eq: { a: 1 } } } })).rejects.toThrow(KvdbQueryError);
  });
});
