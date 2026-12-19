import { Readable } from "node:stream";
import { describe, expect, it, vi } from "vitest";
import {
  BlobStorage,
  Cache,
  KVDB,
  KvdbIdempotencyError,
  KvdbQueryError,
  KvdbSerializationError,
  MemoryStore,
  getNextCronTime,
  isWriteContentionError,
} from "../../src/index.js";
import { compileWhere } from "../../src/query/compiler.js";
import { evaluateQuery } from "../../src/query/evaluator.js";
import { parseWhere } from "../../src/query/parser.js";
import { compileMongoFilter } from "../../src/drivers/mongodb/compiler.js";
import { SqliteDialect } from "../../src/drivers/sqlite/dialect.js";
import { RedisDriver } from "../../src/drivers/redis/redis-driver.js";

describe("v2.0.0 Edge Cases & High-Priority Fixes", () => {
  it("does not count misses, empty queries, or no-op deletes/restores as metrics.errors", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const t = db.table<{ name: string }>("metrics_ok");

    expect(await t.get("missing")).toBeUndefined();
    expect(await t.getMany(["m1", "m2"])).toEqual([undefined, undefined]);
    expect(await t.find({ where: { name: "nobody" } })).toEqual([]);
    expect(await t.delete("missing")).toBe(false);
    expect(await t.deleteMany(["m1", "m2"])).toBe(0);
    expect(await t.restore("missing")).toBe(false);

    const metrics = db.getMetrics();
    expect(metrics.reads).toBeGreaterThanOrEqual(3);
    expect(metrics.deletes).toBeGreaterThanOrEqual(2);
    expect(metrics.errors).toBe(0);
  });

  it("enforces identical $like wildcard caps across parser, SQL compiler, and Mongo compiler, and treats \\ and | literally", async () => {
    // 13 literal segments separated by 12 '%' wildcards -> valid under collapsed-% rule
    const twelveWildcards = "a%b%c%d%e%f%g%h%i%j%k%l%m";
    const parsedOk = parseWhere({ code: { $like: twelveWildcards } });
    expect(() => compileWhere(parsedOk, new SqliteDialect())).not.toThrow();
    expect(() => compileMongoFilter(parsedOk)).not.toThrow();

    // 12 literal segments with 13 '%' wildcards -> rejected consistently everywhere
    const thirteenWildcards = "%a%b%c%d%e%f%g%h%i%j%k%l%";
    expect(() => parseWhere({ code: { $like: thirteenWildcards } })).toThrow(KvdbQueryError);
    const manualAst = {
      kind: "cmp" as const,
      op: "$like" as const,
      path: { source: "code", sourceKind: "value" as const, segments: [{ key: "code" }] },
      value: thirteenWildcards,
    };
    expect(() => compileWhere(manualAst, new SqliteDialect())).toThrow(KvdbQueryError);
    expect(() => compileMongoFilter(manualAst)).toThrow(KvdbQueryError);

    // Literal backslash and pipe parity between SQLite and JS evaluator
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const t = db.table<{ code: string }>("like_escape");
    await t.set("hit", { code: "a\\b|c_1" });
    await t.set("miss1", { code: "ab|c_1" });
    await t.set("miss2", { code: "a\\b||c_1" });

    const where = { code: { $like: "a\\b|c%" } };
    const sqlMatches = await t.find({ where });
    expect(sqlMatches.map((r) => r.key)).toEqual(["hit"]);

    const ast = parseWhere(where);
    expect(evaluateQuery(ast, { code: "a\\b|c_1" })).toBe(true);
    expect(evaluateQuery(ast, { code: "ab|c_1" })).toBe(false);
    expect(evaluateQuery(ast, { code: "a\\b||c_1" })).toBe(false);
  });

  it("enforces strict JSON value types on SQLite comparisons (no bool/int or text/number coercion)", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const t = db.table<{ active?: boolean | number; count?: number | string | boolean }>("sqlite_types");
    await t.set("bool_true", { active: true, count: true });
    await t.set("bool_false", { active: false, count: false });
    await t.set("num_one", { active: 1, count: 10 });
    await t.set("num_zero", { active: 0, count: 0 });
    await t.set("str_hi", { count: "hello" });

    expect((await t.find({ where: { active: true } })).map((r) => r.key)).toEqual(["bool_true"]);
    expect((await t.find({ where: { active: false } })).map((r) => r.key)).toEqual(["bool_false"]);
    expect((await t.find({ where: { active: { $ne: true } } })).map((r) => r.key).sort()).toEqual([
      "bool_false",
      "num_one",
      "num_zero",
      "str_hi",
    ]);
    expect((await t.find({ where: { count: { $gt: 5 } } })).map((r) => r.key)).toEqual(["num_one"]);
    expect((await t.find({ where: { count: { $lt: 100 } } })).map((r) => r.key).sort()).toEqual([
      "num_one",
      "num_zero",
    ]);
    expect((await t.find({ where: { count: { $in: [10, "hello"] } } })).map((r) => r.key).sort()).toEqual([
      "num_one",
      "str_hi",
    ]);
  });

  it("recognizes SQLite BUSY/LOCKED and MySQL 1205 in isWriteContentionError", () => {
    expect(isWriteContentionError({ code: "SQLITE_BUSY" })).toBe(true);
    expect(isWriteContentionError({ code: "SQLITE_LOCKED" })).toBe(true);
    expect(isWriteContentionError({ errcode: 5 })).toBe(true);
    expect(isWriteContentionError({ errcode: 6 })).toBe(true);
    expect(isWriteContentionError({ errno: 1205 })).toBe(true);
    expect(isWriteContentionError({ code: "ERR_SQLITE_ERROR", message: "database is locked" })).toBe(true);
    expect(isWriteContentionError({ code: "ERR_SQLITE_ERROR", message: "no such table" })).toBe(false);
  });

  it("uses Redis Lua nativeAcquireLockWithFence for distributed monotonic fencing tokens", async () => {
    let seq = 10;
    const held = new Map<string, string>();
    const mockClient = {
      eval: vi.fn(async (_script: string, _numKeys: number, lockKey: string, fenceKey: string, token: string) => {
        expect(fenceKey).toBe(`${lockKey}:__fence`);
        if (held.has(lockKey)) return 0;
        held.set(lockKey, token);
        return ++seq;
      }),
      quit: vi.fn().mockResolvedValue("OK"),
    };
    const driver = new RedisDriver(
      mockClient as unknown as ConstructorParameters<typeof RedisDriver>[0],
      "app:",
    );

    const fence1 = await driver.nativeAcquireLockWithFence("lock:order:1", "tok1", 5000);
    expect(fence1).toBe(11);
    const contended = await driver.nativeAcquireLockWithFence("lock:order:1", "tok2", 5000);
    expect(contended).toBeNull();
    held.clear();
    const fence2 = await driver.nativeAcquireLockWithFence("lock:order:1", "tok3", 5000);
    expect(fence2).toBe(12);
  });

  it("rejects asymmetric idempotency fingerprints and transitions non-serializable results to rejected", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });

    // First call omits fingerprint, second provides one -> must reject
    await db.idempotent("asym:1", async () => ({ ok: true }));
    await expect(
      db.idempotent("asym:1", async () => ({ ok: true }), { fingerprint: "sha256:abc" }),
    ).rejects.toThrow(KvdbIdempotencyError);

    // Non-serializable result must NOT leave the record stuck in pending
    await expect(
      db.idempotent("badres:1", async () => new Set([1, 2]) as unknown as string, {
        timeoutMs: 200,
      }),
    ).rejects.toThrow(KvdbSerializationError);

    // Retry succeeds immediately without waiting for timeout
    const retried = await db.idempotent("badres:1", async () => "recovered", {
      timeoutMs: 200,
    });
    expect(retried).toBe("recovered");
  });

  it("invalidates stale cached entries on skipCache: true writes (direct and autoBatch)", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const cache = new Cache({ stores: [new MemoryStore()] });
    const t = db.table<{ v: number }>("skip_cache_direct", { cache });

    await t.set("k", { v: 1 });
    expect(await t.get("k")).toEqual({ v: 1 });
    await t.set("k", { v: 2 }, { skipCache: true });
    expect(await t.get("k")).toEqual({ v: 2 });

    await using batchDb = KVDB.open(":memory:", {
      autoBatch: { maxBatchSize: 10, maxWaitMs: 500, adaptive: false },
    });
    const batchCache = new Cache({ stores: [new MemoryStore()] });
    const bt = batchDb.table<{ v: number }>("skip_cache_batch", { cache: batchCache });
    await bt.set("k", { v: 1 });
    await bt.flush();
    expect(await bt.get("k")).toEqual({ v: 1 });

    await bt.set("k", { v: 2 }, { skipCache: true });
    await bt.flush();
    expect(await bt.get("k")).toEqual({ v: 2 });
  });

  it("does not overwrite a concurrent write that lands during getOrSet double-check", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const t = db.table<string>("get_or_set_race");
    const origGet = t.get.bind(t);
    let raced = false;
    let getCount = 0;

    vi.spyOn(t, "get").mockImplementation(async (k, opts) => {
      getCount += 1;
      const res = await origGet(k, opts);
      // Inject concurrent write right after the driver read inside doubleChecked (2nd get call)
      if (!raced && getCount === 2) {
        raced = true;
        await t.set(k, "concurrent-winner");
      }
      return res;
    });

    const val = await t.getOrSet("raceKey", async () => "stale-factory");
    expect(val).toBe("concurrent-winner");
    expect(await origGet("raceKey")).toBe("concurrent-winner");
  });

  it("does not close caller-owned Cache instances on dropTable() or KVDB.close()", async () => {
    const sharedCache = new Cache({ stores: [new MemoryStore()] });
    const closeSpy = vi.spyOn(sharedCache, "close");

    const db = KVDB.open(":memory:", { autoBatch: false, cache: sharedCache });
    const t = db.table<string>("owned_check");
    await t.set("a", "1");
    await db.dropTable("owned_check");
    await db.close();

    expect(closeSpy).not.toHaveBeenCalled();
    await sharedCache.set("still:alive", "yes");
    expect(await sharedCache.get("still:alive")).toBe("yes");
    await sharedCache.close();
  });

  it("handles DST spring-forward, fall-back, half-hour DST, leap day, and UTC default in Cron", () => {
    // Spring-forward gap: America/New_York 2026-03-08 skips 02:00 local -> jumps to 2026-03-09 02:00 EDT (06:00 UTC)
    const beforeSpring = Date.UTC(2026, 2, 8, 6, 30, 0);
    expect(new Date(getNextCronTime("0 2 * * *", beforeSpring, "America/New_York")).toISOString()).toBe(
      "2026-03-09T06:00:00.000Z",
    );

    // Fall-back overlap: America/New_York 2026-11-01 01:00 occurs twice (05:00 UTC EDT, then 06:00 UTC EST)
    const firstFall = getNextCronTime("0 1 * * *", Date.UTC(2026, 10, 1, 4, 30, 0), "America/New_York");
    expect(new Date(firstFall).toISOString()).toBe("2026-11-01T05:00:00.000Z");

    // Half-hour DST: Australia/Lord_Howe 2026-04-05
    const lordHowe = getNextCronTime("45 1 * * *", Date.UTC(2026, 3, 4, 14, 0, 0), "Australia/Lord_Howe");
    expect(new Date(lordHowe).toISOString()).toBe("2026-04-04T14:45:00.000Z");

    // Leap day Feb 29
    const leap = getNextCronTime("0 0 29 2 *", Date.UTC(2026, 0, 1, 0, 0, 0), "UTC");
    expect(new Date(leap).toISOString()).toBe("2028-02-29T00:00:00.000Z");

    // Default timezone is UTC
    const base = Date.UTC(2026, 0, 1, 1, 0, 0);
    expect(getNextCronTime("0 2 * * *", base)).toBe(getNextCronTime("0 2 * * *", base, "UTC"));
  });

  it("verifies streaming Blob SHA-256 checksums and supports zero-byte blobs", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const table = db.table("blob_stream_check");

    // Zero-byte blob
    const emptyMeta = await BlobStorage.putBlob(table, "empty.bin", Buffer.alloc(0));
    expect(emptyMeta.size).toBe(0);
    expect(emptyMeta.checksum).toMatch(/^[a-f0-9]{64}$/);
    expect(await BlobStorage.getBlob(table, "empty.bin")).toEqual(Buffer.alloc(0));

    // Streaming round-trip + corruption detection
    const payload = Buffer.from("streamed-payload-data");
    const meta = await BlobStorage.putBlobStream(table, "s1.bin", Readable.from([payload]));
    expect(meta.checksum).toMatch(/^[a-f0-9]{64}$/);

    const chunks: Buffer[] = [];
    for await (const chunk of BlobStorage.getBlobStream(table, "s1.bin")) {
      chunks.push(chunk);
    }
    expect(Buffer.concat(chunks)).toEqual(payload);

    // Corrupt chunk -> stream rejects on checksum mismatch
    const chunkKey = `_blob:s1.bin:v:${meta.version}:chunk:0`;
    const bad = Buffer.from(payload);
    bad[0] = bad[0]! ^ 0xff;
    await table.set(chunkKey, bad.toString("base64"));

    await expect(async () => {
      for await (const _chunk of BlobStorage.getBlobStream(table, "s1.bin")) {
        // drain
      }
    }).rejects.toThrow(KvdbSerializationError);
  });
});
