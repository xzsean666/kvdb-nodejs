import { describe, it, expect, afterEach } from "vitest";
import { KVDB } from "../../src/core/kvdb.js";
import { parseWhere } from "../../src/query/parser.js";
import { evaluateQuery } from "../../src/query/evaluator.js";
import { compileWhere } from "../../src/query/compiler.js";
import { PostgresDialect } from "../../src/drivers/postgres/dialect.js";
import { MysqlDialect } from "../../src/drivers/mysql/dialect.js";
import { compileMongoFilter } from "../../src/drivers/mongodb/compiler.js";
import { RedisDriver } from "../../src/drivers/redis/redis-driver.js";

describe("TASK-053: $all / $size Array Operators & Redis Native Fast-Paths", () => {
  const dbs: KVDB[] = [];
  afterEach(async () => {
    while (dbs.length > 0) {
      await dbs.pop()!.close();
    }
  });

  it("supports $all and $size accurately across SQLite KV & SchemaTables", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:", autoBatch: false });
    dbs.push(db);
    const items = db.table("posts");

    await items.set("p1", { tags: ["ts", "node", "sqlite"], nums: [1, 2, 3], meta: [{ a: 1 }, { b: 2 }] });
    await items.set("p2", { tags: ["ts", "redis"], nums: [1, "2"] });
    await items.set("p3", { tags: "not-an-array" });

    // $size
    const size3 = await items.find({ where: { tags: { $size: 3 } } });
    expect(size3.map((r) => r.key)).toEqual(["p1"]);

    // $all with strings, numbers (must not coerce string "2" to number 2), and objects
    const allTsNode = await items.find({ where: { tags: { $all: ["node", "ts"] } } });
    expect(allTsNode.map((r) => r.key)).toEqual(["p1"]);

    const numNotStr = await items.find({ where: { nums: { $all: [1, 2] } } });
    expect(numNotStr.map((r) => r.key)).toEqual(["p1"]);

    const objAll = await items.find({ where: { meta: { $all: [{ b: 2 }] } } });
    expect(objAll.map((r) => r.key)).toEqual(["p1"]);

    // Empty $all matches nothing
    const emptyAll = await items.find({ where: { tags: { $all: [] } } });
    expect(emptyAll).toEqual([]);

    // Invalid operands rejected cleanly
    expect(() => parseWhere({ tags: { $size: -1 } })).toThrow(/non-negative safe integer/i);
    expect(() => parseWhere({ tags: { $all: "ts" } })).toThrow(/expects an array/i);

    // SchemaTable json column root $size and $all
    const tagged = db.table("tagged_docs", {
      schema: {
        primaryKey: { name: "id", type: "string" },
        keys: { labels: { type: "json" } },
      },
      autoBatch: false,
    });
    await tagged.set("d1", { title: "Doc 1" }, { keys: { labels: ["prod", "v2"] } });
    await tagged.set("d2", { title: "Doc 2" }, { keys: { labels: ["dev"] } });

    const matchedSchema = await tagged.find({
      keys: { labels: { $size: 2, $all: ["v2", "prod"] } },
    });
    expect(matchedSchema.map((r) => r.key)).toEqual(["d1"]);
  });

  it("compiles and evaluates $all & $size consistently across Evaluator, PG, MySQL & Mongo", () => {
    const ast = parseWhere({ tags: { $size: 2, $all: ["a", "b"] } });
    expect(evaluateQuery(ast, { tags: ["b", "a"] })).toBe(true);
    expect(evaluateQuery(ast, { tags: ["a", "b", "c"] })).toBe(false);
    expect(evaluateQuery(ast, { tags: ["a", "c"] })).toBe(false);
    expect(evaluateQuery(parseWhere({ tags: { $all: [] } }), { tags: ["a"] })).toBe(false);

    const pgFrag = compileWhere(ast, new PostgresDialect("value"));
    expect(pgFrag.sql).toContain("jsonb_array_length");
    expect(pgFrag.sql).toContain("@>");
    expect(pgFrag.params).toEqual([2, '["a"]', '["b"]']);

    const myFrag = compileWhere(ast, new MysqlDialect("value"));
    expect(myFrag.sql).toContain("JSON_LENGTH");
    expect(myFrag.sql).toContain("JSON_CONTAINS");
    expect(myFrag.params).toEqual([2, '"a"', '"b"']);

    const mongoFilter = compileMongoFilter(ast);
    expect(mongoFilter).toEqual({
      $and: [{ "doc.tags": { $size: 2 } }, { "doc.tags": { $all: ["a", "b"] } }],
    });
  });

  it("uses 1-RTT native Redis fast-paths in LockManager & RateLimiter", async () => {
    const store = new Map<string, { val: string; exp: number }>();
    const calls: string[] = [];

    const mockRedis = {
      async set(key: string, val: string, _px?: string, ttl?: number, nx?: string) {
        calls.push(`SET:${key}`);
        const existing = store.get(key);
        if (nx === "NX" && existing && existing.exp > Date.now()) {
          return null;
        }
        store.set(key, { val, exp: ttl ? Date.now() + ttl : Infinity });
        return "OK";
      },
      async eval(script: string, numKeys: number, ...args: string[]) {
        calls.push(`EVAL:${numKeys}`);
        const keys = args.slice(0, numKeys);
        const argv = args.slice(numKeys);
        if (script.includes("INCR")) {
          const existing = store.get(keys[0]!);
          if (existing && existing.exp > Date.now()) {
            return 0;
          }
          store.set(keys[0]!, { val: argv[0]!, exp: Date.now() + Number(argv[1]) });
          const fenceKey = keys[1]!;
          const prevFence = Number(store.get(fenceKey)?.val ?? "0");
          const nextFence = prevFence + 1;
          store.set(fenceKey, { val: String(nextFence), exp: Date.now() + Number(argv[2]) });
          return nextFence;
        }
        if (script.includes("PEXPIRE")) {
          const item = store.get(keys[0]!);
          if (item && item.val === argv[0] && item.exp > Date.now()) {
            item.exp = Date.now() + Number(argv[1]);
            return 1;
          }
          return 0;
        }
        if (script.includes("redis.call('DEL'")) {
          const item = store.get(keys[0]!);
          if (item && item.val === argv[0]) {
            store.delete(keys[0]!);
            return 1;
          }
          return 0;
        }
        if (script.includes("windowMs")) {
          const curItem = store.get(keys[0]!);
          const prevItem = store.get(keys[1]!);
          const cur = curItem && curItem.exp > Date.now() ? Number(curItem.val) : 0;
          const prev = prevItem && prevItem.exp > Date.now() ? Number(prevItem.val) : 0;
          const tokens = Number(argv[0]);
          const windowMs = Number(argv[1]);
          const limit = Number(argv[2]);
          const elapsed = Number(argv[3]);
          const ttlMs = Number(argv[4]);
          const weight = Math.max(0, 1 - elapsed / windowMs);
          const nextCur = cur + tokens;
          const estimated = Math.floor(prev * weight + nextCur);
          if (estimated <= limit) {
            store.set(keys[0]!, { val: String(nextCur), exp: Date.now() + ttlMs });
            return [1, estimated];
          }
          return [0, estimated];
        }
        return [false, -2];
      },
    } as any;

    const driver = new RedisDriver(mockRedis, "");
    const db = new KVDB({
      driver: "redis",
      tablePrefix: "t53_",
    });
    (db as any).driverPromise = Promise.resolve(driver);
    dbs.push(db);

    const h1 = await db.acquireLock("job:1", { ttlMs: 5000, waitTimeoutMs: 50 });
    expect(h1).not.toBeNull();
    expect(h1!.fencingToken).toBe(1);
    const h2 = await db.acquireLock("job:1", { ttlMs: 5000, waitTimeoutMs: 20, retryIntervalMs: 10 });
    expect(h2).toBeNull();

    expect(await h1!.extend(8000)).toBe(true);
    expect(await h1!.release()).toBe(true);
    expect(await h1!.extend(8000)).toBe(false);

    const h3 = await db.acquireLock("job:1", { ttlMs: 5000, waitTimeoutMs: 50 });
    expect(h3).not.toBeNull();
    expect(h3!.fencingToken).toBe(2);
    await h3!.release();

    const limiter = db.rateLimiter({ limit: 2, windowMs: 10_000 });
    const r1 = await limiter.consume("ip:1");
    const r2 = await limiter.consume("ip:1");
    const r3 = await limiter.consume("ip:1");
    expect(r1.allowed).toBe(true);
    expect(r2.allowed).toBe(true);
    expect(r3.allowed).toBe(false);
    expect(r3.current).toBe(3);

    expect(calls.some((c) => c === "EVAL:2")).toBe(true);
  });
});
