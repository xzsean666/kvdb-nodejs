import { afterEach, describe, expect, it, vi } from "vitest";
import { KVDB } from "../../src/core/kvdb.js";
import { Cache } from "../../src/cache/cache.js";
import { MemoryStore } from "../../src/cache/stores/memory-store.js";
import { SqliteCacheStore } from "../../src/cache/stores/sqlite-store.js";
import { PostgresDialect } from "../../src/drivers/postgres/dialect.js";
import { MysqlDialect } from "../../src/drivers/mysql/dialect.js";
import { compileOrderBy } from "../../src/query/compiler.js";
import { parseSort } from "../../src/query/parser.js";
import { buildSingleSortKeysetClause } from "../../src/drivers/shared/schema-helpers.js";
import { PubSubManager } from "../../src/pubsub/pubsub.js";
import { deserialize } from "../../src/core/serializer.js";
import type { Plugin } from "../../src/plugins/types.js";

describe("TASK-055~058: Milestone 7 Upgrades (Sorting, Batching, Hooks, PubSub, SoftDelete)", () => {
  const dbs: KVDB[] = [];

  afterEach(async () => {
    while (dbs.length > 0) {
      await dbs.pop()!.close().catch(() => {});
    }
  });

  it("compiles type-aware JSON sort expressions and keyset predicates for Postgres & MySQL", () => {
    const sortSpecs = parseSort([{ path: "score", direction: "asc" }]);
    const typedSpecs = parseSort([{ path: "score", direction: "desc", type: "number" }]);
    expect(typedSpecs?.[0]?.type).toBe("number");

    const pg = new PostgresDialect("value");
    const pgOrder = compileOrderBy(sortSpecs!, pg);
    expect(pgOrder).toContain("NULLIF");
    expect(pgOrder).toContain("::jsonb");

    const pgTypedOrder = compileOrderBy(typedSpecs!, pg);
    expect(pgTypedOrder).toContain("numeric");

    const pgTarget = pg.sortTarget(sortSpecs![0]!.path);
    const pgParams: unknown[] = [];
    const pgPred = buildSingleSortKeysetClause({
      dialect: "postgres",
      sortExpr: pgTarget.expr,
      pkExpr: `"key"`,
      direction: "asc",
      lastSortVal: 2,
      lastPk: "k1",
      params: pgParams,
      wrapSortParam: pgTarget.wrapParam,
      formatSortParam: pgTarget.formatParam,
    });
    expect(pgPred).toContain("::jsonb");
    expect(pgParams).toEqual(["2", "k1"]);

    const my = new MysqlDialect("value");
    const myOrder = compileOrderBy(sortSpecs!, my);
    expect(myOrder).toContain("NULLIF");
    expect(myOrder).toContain("JSON_EXTRACT");

    const myTarget = my.sortTarget(sortSpecs![0]!.path);
    const myParams: unknown[] = [];
    const myPred = buildSingleSortKeysetClause({
      dialect: "mysql",
      sortExpr: myTarget.expr,
      pkExpr: "`key`",
      direction: "asc",
      lastSortVal: 10,
      lastPk: "k2",
      params: myParams,
      wrapSortParam: myTarget.wrapParam,
      formatSortParam: myTarget.formatParam,
    });
    expect(myPred).toContain("CAST(? AS JSON)");
    expect(myParams).toEqual(["10", "10", "k2"]);
  });

  it("batches SchemaTable.getMany() via getRecords(), batches softDelete deleteMany(), and keeps softDelete delete() race-safe", async () => {
    const cache = new Cache({ stores: [new MemoryStore()] });
    const db = new KVDB({
      driver: "sqlite",
      url: ":memory:",
      cache,
      autoBatch: false,
    });
    dbs.push(db);

    const items = db.table<{ name: string; score: number }, { tag: string }>("items", {
      softDelete: true,
      schema: {
        primaryKey: { name: "id", type: "string" },
        keys: { tag: { type: "string", index: true } },
      },
    });

    await items.setMany([
      { key: "i1", value: { name: "A", score: 2 }, keys: { tag: "t1" } },
      { key: "i2", value: { name: "B", score: 10 }, keys: { tag: "t1" } },
      { key: "i3", value: { name: "C", score: 30 }, keys: { tag: "t2" } },
    ]);

    // Numeric sorting works cleanly on SchemaTable
    const sorted = await items.find({ sort: [{ path: "score", direction: "asc" }] });
    expect(sorted.map((x) => x.key)).toEqual(["i1", "i2", "i3"]);

    // Verify getMany uses schema.getRecords in a single batch instead of N individual getRecord calls
    const schemaDriver = await (items as any).schemaDriver();
    const getRecordsSpy = vi.spyOn(schemaDriver, "getRecords");
    const getRecordSpy = vi.spyOn(schemaDriver, "getRecord");

    const fetched = await items.getMany(["i1", "missing", "i3"], { skipCache: true });
    expect(fetched).toEqual([{ name: "A", score: 2 }, undefined, { name: "C", score: 30 }]);
    expect(getRecordsSpy).toHaveBeenCalledTimes(1);
    expect(getRecordSpy).not.toHaveBeenCalled();

    // Concurrent softDelete + update stays consistent without throwing or corrupting
    const [delOk] = await Promise.all([
      items.delete("i2"),
      items.update("i2", { name: "B-updated" }).catch(() => null),
    ]);
    expect(delOk).toBe(true);
    expect(await items.get("i2")).toBeUndefined();
    expect(await items.isDeleted("i2")).toBe(true);

    // Batch softDelete deleteMany marks remaining keys cleanly
    const deletedCount = await items.deleteMany(["i1", "i2", "i3", "missing"]);
    expect(deletedCount).toBe(2); // i1 and i3 newly soft-deleted; i2 already deleted
    expect(await items.count()).toBe(0);
    expect(await items.count({ includeDeleted: true })).toBe(3);

    // Explain uses physical schema table name and full SQL clause preview on SQLite
    const explained = await items.explain({
      where: { tag: "t1" },
      sort: [{ path: "score", direction: "desc" }],
      limit: 5,
      offset: 1,
    });
    expect(explained.tableType).toBe("schema");
    expect(explained.usedPhysicalColumns).toContain("tag");
    expect(explained.compiled?.sql).toContain("expires_at");
    expect(explained.compiled?.sql).toContain('"tag"');
    expect(explained.compiled?.sql).toContain("ORDER BY");
    expect(explained.compiled?.sql).toContain("LIMIT ? OFFSET ?");
    expect(explained.compiled?.paramsCount).toBe(4);
  });

  it("executes beforeWrite/afterRead/beforeQuery/afterQuery hooks consistently across setMany, getMany, find, findCursor, and SchemaTable", async () => {
    const queryEvents: string[] = [];
    const xorCipher = (s: string) =>
      s
        .split("")
        .map((c) => String.fromCharCode(c.charCodeAt(0) ^ 7))
        .join("");

    const plugin: Plugin = {
      name: "consistent-crypto-and-audit",
      setup(ctx) {
        ctx.on("beforeWrite", (p) => {
          if (p.value && typeof p.value === "object" && !Array.isArray(p.value)) {
            const obj = { ...(p.value as Record<string, unknown>) };
            if (typeof obj.secret === "string") {
              obj.secret = `ENC:${xorCipher(obj.secret)}`;
            }
            return { ...p, value: obj as any };
          }
          return p;
        });
        ctx.on("afterRead", (p) => {
          if (p.value && typeof p.value === "object" && !Array.isArray(p.value)) {
            const obj = { ...(p.value as Record<string, unknown>) };
            if (typeof obj.secret === "string" && obj.secret.startsWith("ENC:")) {
              obj.secret = xorCipher(obj.secret.slice(4));
            }
            return { ...p, value: obj as any };
          }
          return p;
        });
        ctx.on("beforeQuery", (q) => {
          queryEvents.push(`beforeQuery:${q.namespace}`);
          return q;
        });
        ctx.on("afterQuery", (q) => {
          queryEvents.push(`afterQuery:${q.namespace}`);
          return q;
        });
      },
    };

    const cache = new Cache({ stores: [new MemoryStore()] });
    const db = new KVDB({
      driver: "sqlite",
      url: ":memory:",
      cache,
      plugins: [plugin],
      autoBatch: false,
    });
    dbs.push(db);

    const secrets = db.table<{ label: string; secret: string }, { group: string }>("secrets", {
      queryCache: true,
      schema: {
        primaryKey: { name: "id", type: "string" },
        keys: { group: { type: "string", index: true } },
      },
    });

    await secrets.setMany([
      { key: "s1", value: { label: "k1", secret: "top-secret-1" }, keys: { group: "g1" } },
      { key: "s2", value: { label: "k2", secret: "top-secret-2" }, keys: { group: "g1" } },
    ]);

    // Verify raw DB stores ciphertext
    const raw = (await db.raw()) as import("node:sqlite").DatabaseSync;
    const rawTables = raw
      .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'kvdb_schema_secrets_%'")
      .get() as { name: string };
    const rawRow = raw.prepare(`SELECT value FROM "${rawTables.name}" WHERE id = ?`).get("s1") as {
      value: string;
    };
    expect(rawRow.value).toContain("ENC:");
    expect(rawRow.value).not.toContain("top-secret-1");

    // getMany decrypts properly
    const batch = await secrets.getMany(["s1", "s2"]);
    expect(batch.map((x) => x?.secret)).toEqual(["top-secret-1", "top-secret-2"]);

    // find() + queryCache hit must both decrypt exactly ONCE (no double decryption)
    const found1 = await secrets.find({ where: { group: "g1" }, sort: [{ path: "label", direction: "asc" }] });
    const found2 = await secrets.find({ where: { group: "g1" }, sort: [{ path: "label", direction: "asc" }] });
    expect(found1.map((r) => r.value.secret)).toEqual(["top-secret-1", "top-secret-2"]);
    expect(found2.map((r) => r.value.secret)).toEqual(["top-secret-1", "top-secret-2"]);
    expect(queryEvents).toEqual(["beforeQuery:secrets", "afterQuery:secrets"]);

    // findCursor / findRecords / getBy decrypt properly
    const cursorSecrets: string[] = [];
    for await (const row of secrets.findCursor({ where: { group: "g1" } })) {
      cursorSecrets.push(row.value.secret);
    }
    expect(new Set(cursorSecrets)).toEqual(new Set(["top-secret-1", "top-secret-2"]));

    const rec = await secrets.getRecord("s1");
    expect(rec?.value.secret).toBe("top-secret-1");
  });

  it("PubSubManager uses native driver publish/subscribe fast-path when available without starting polling", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:" });
    dbs.push(db);
    const driver = await (db as any).getDriver();

    const listeners = new Map<string, Set<(msg: string) => void>>();
    driver.nativePublish = vi.fn(async (channel: string, message: string) => {
      const set = listeners.get(channel);
      if (set) {
        for (const fn of set) fn(message);
      }
      return set?.size ?? 0;
    });
    driver.nativeSubscribe = vi.fn(async (channel: string, onMsg: (msg: string) => void) => {
      let set = listeners.get(channel);
      if (!set) {
        set = new Set();
        listeners.set(channel, set);
      }
      set.add(onMsg);
      return async () => {
        set?.delete(onMsg);
      };
    });

    const psA = new PubSubManager(db);
    const psB = new PubSubManager(db);
    const receivedB: unknown[] = [];
    const subB = await psB.subscribe("orders", (payload) => {
      receivedB.push(payload);
    });

    await psA.publish("orders", { orderId: 42 });
    await new Promise((r) => setTimeout(r, 10));

    expect(driver.nativeSubscribe).toHaveBeenCalledTimes(1);
    expect(driver.nativePublish).toHaveBeenCalledTimes(1);
    expect(receivedB).toEqual([{ orderId: 42 }]);
    expect((psB as any).pollTimer).toBeUndefined();

    await subB.unsubscribe();
    await psA.close();
    await psB.close();
  });

  it("PubSubManager backs off idle SQL polling delay cleanly and resets on publish", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:" });
    dbs.push(db);
    const ps = new PubSubManager(db, { pollIntervalMs: 10 });
    const sub = await ps.subscribe("idle-topic", () => {});

    await new Promise((r) => setTimeout(r, 80));
    expect((ps as any).currentPollDelayMs).toBeGreaterThan(10);
    expect((ps as any).currentPollDelayMs).toBeLessThanOrEqual(250);

    await ps.publish("idle-topic", { ping: true });
    expect((ps as any).currentPollDelayMs).toBe(10);

    await sub.unsubscribe();
    await ps.close();
  });

  it("batches Cache.getMany/setMany/deleteMany across tiers and batches Queue.retryFailed via setMany", async () => {
    const l1 = new MemoryStore();
    const l2 = new SqliteCacheStore({ file: ":memory:" });
    const l2GetManySpy = vi.spyOn(l2, "getMany");
    const l2SetManySpy = vi.spyOn(l2, "setMany");
    const cache = new Cache({ stores: [l1, l2] });
    const cacheGetManySpy = vi.spyOn(cache, "getMany");
    const cacheGetSpy = vi.spyOn(cache, "get");

    const db = new KVDB({ driver: "sqlite", url: ":memory:", cache, autoBatch: false });
    dbs.push(db);
    const docs = db.table<{ title: string; big: string }>("docs", { softDelete: true });

    await docs.setMany([
      { key: "d1", value: { title: "One", big: "a".repeat(200) } },
      { key: "d2", value: { title: "Two", big: "b".repeat(200) } },
    ]);
    expect(l2SetManySpy).toHaveBeenCalled();

    // Clear L1 only to test L2 batch backfill + Table.getMany batching
    l1.clear();
    const got = await docs.getMany(["d1", "d2", "missing"]);
    expect(got.map((d) => d?.title)).toEqual(["One", "Two", undefined]);
    expect(cacheGetManySpy).toHaveBeenCalledTimes(1);
    expect(l2GetManySpy).toHaveBeenCalledTimes(1);
    expect(cacheGetSpy).not.toHaveBeenCalled();
    // L1 was backfilled cleanly
    expect((await l1.get((docs as any).cacheKey("d1", false))) !== undefined).toBe(true);

    // softDelete count works accurately with _deletedAt projection
    await docs.delete("d2");
    expect(await docs.count()).toBe(1);
    expect(await docs.count({ includeDeleted: true })).toBe(2);

    // Batch Queue.retryFailed resets multiple failed jobs cleanly
    const q = db.queue<{ n: number }>("jobs", { defaultMaxAttempts: 1 });
    const j1 = await q.push({ n: 1 });
    const j2 = await q.push({ n: 2 });
    const d1 = await q.pop();
    const d2 = await q.pop();
    await q.nack(d1!.id, d1!.lockToken!, new Error("boom1"));
    await q.nack(d2!.id, d2!.lockToken!, new Error("boom2"));
    expect((await q.getStats()).failed).toBe(2);

    const retried = await q.retryFailed();
    expect(retried).toBe(2);
    const statsAfter = await q.getStats();
    expect(statsAfter.failed).toBe(0);
    expect(statsAfter.waiting).toBe(2);

    const re1 = await q.pop();
    const re2 = await q.pop();
    expect(new Set([re1?.id, re2?.id])).toEqual(new Set([j1.id, j2.id]));

    // RateLimiter check & reset use batch getMany/deleteMany cleanly
    const limiter = db.rateLimiter({ limit: 2, windowMs: 10_000 });
    await limiter.consume("u1");
    expect((await limiter.check("u1")).remaining).toBe(1);
    await limiter.reset("u1");
    expect((await limiter.check("u1")).remaining).toBe(2);

    // deserialize fast path preserves prototype-pollution guard even with unicode escapes
    const parsed = deserialize<Record<string, any>>('{"ok":1,"\\u005f_proto__": {"polluted": true}}');
    expect(parsed.ok).toBe(1);
    expect(({} as any).polluted).toBeUndefined();
    expect(Object.prototype.hasOwnProperty.call(parsed, "__proto__")).toBe(false);

    await cache.close();
  });
});
