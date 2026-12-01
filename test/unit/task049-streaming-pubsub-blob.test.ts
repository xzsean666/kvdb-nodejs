import { afterEach, describe, expect, it } from "vitest";
import { KVDB } from "../../src/core/kvdb.js";
import { Cache } from "../../src/cache/cache.js";
import { MemoryStore } from "../../src/cache/stores/memory-store.js";
import { PubSubManager } from "../../src/pubsub/pubsub.js";
import { PostgresDriver } from "../../src/drivers/postgres/postgres-driver.js";
import { MysqlDriver } from "../../src/drivers/mysql/mysql-driver.js";
import { parseWhere } from "../../src/query/parser.js";

describe("TASK-049: True LRU, Keyset Cursors, PubSub Burst & Streaming Blob", () => {
  const dbs: KVDB[] = [];

  afterEach(async () => {
    while (dbs.length > 0) {
      await dbs.pop()!.close().catch(() => {});
    }
  });

  it("SQLite statement cache refreshes LRU order on hit", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:", autoBatch: false });
    dbs.push(db);
    const docs = db.table<{ idx: number }>("lru_docs");
    await docs.set("d1", { idx: 1 });

    // Populate statement #1 ("f0")
    await docs.find({ where: { f0: { $exists: true } } });

    const driver = (await (docs as any).deps.getDriver()) as any;
    const stmtCache = driver.queryStatements as Map<string, unknown>;
    const firstSql = Array.from(stmtCache.keys())[0]!;

    // Fill 127 other distinct SQL shapes, refreshing firstSql halfway
    for (let i = 1; i <= 127; i++) {
      if (i === 64) {
        await docs.find({ where: { f0: { $exists: true } } });
      }
      await docs.find({ where: { [`f${i}`]: { $exists: true } } });
    }
    expect(stmtCache.size).toBe(128);

    // One more unique query triggers eviction: cold f1 should be evicted, hot f0 must remain
    await docs.find({ where: { f_extra: { $exists: true } } });
    expect(stmtCache.size).toBe(128);
    expect(stmtCache.has(firstSql)).toBe(true);
  });

  it("PubSubManager delivers >150 events sharing the exact same millisecond without drops", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:" });
    dbs.push(db);
    await (db as any).getDriver();

    const ps = new PubSubManager(db, { pollIntervalMs: 15, tableName: "_ps_burst" });
    const received: number[] = [];
    const sub = await ps.subscribe<number>("burst", (n) => {
      received.push(n);
    });

    const ts = Date.now() + 10;
    const rawTable = db.table<any>("_ps_burst", { autoBatch: false, cache: false, internal: true });
    const items = Array.from({ length: 150 }, (_, i) => {
      const id = `${String(ts).padStart(15, "0")}_${String(i).padStart(6, "0")}_evt`;
      return {
        key: id,
        value: { channel: "burst", payload: i, timestamp: ts, id, _sender: "remote-node" },
        ttlMs: 60_000,
      };
    });
    await rawTable.setMany(items);

    await new Promise((r) => setTimeout(r, 120));
    expect(received).toHaveLength(150);
    expect(received[0]).toBe(0);
    expect(received[149]).toBe(149);

    await sub.unsubscribe();
    await ps.close();
  });

  it("BlobStorage supports putBlobStream/getBlobStream and isolates chunks from hot point cache", async () => {
    const mem = new MemoryStore({ max: 10 });
    const cache = new Cache({ stores: [mem] });
    const db = new KVDB({
      driver: "sqlite",
      url: ":memory:",
      autoBatch: false,
      cache,
    });
    dbs.push(db);

    const files = db.table<any>("blobs");
    await files.set("hot-key", { ok: true });

    async function* generateChunks() {
      yield Buffer.from("Hello, ");
      yield Buffer.from("streaming ");
      yield Buffer.from("KVDB blobs!");
    }

    const meta = await files.putBlobStream("greeting.txt", generateChunks(), {
      chunkSize: 6,
      contentType: "text/plain",
    });
    expect(meta.size).toBe(28);
    expect(meta.totalChunks).toBe(5);

    // Hot application key must NOT have been evicted from max:10 MemoryStore by blob chunks
    expect(await cache.get("blobs:hot-key")).toEqual({ ok: true });

    const parts: Buffer[] = [];
    for await (const chunk of files.getBlobStream("greeting.txt")) {
      parts.push(chunk);
    }
    expect(Buffer.concat(parts).toString("utf8")).toBe("Hello, streaming KVDB blobs!");

    // Size cap enforcement during streaming
    async function* oversized() {
      yield Buffer.alloc(1024, 1);
      yield Buffer.alloc(1024, 2);
    }
    await expect(
      files.putBlobStream("too-big.bin", oversized(), { maxBlobSize: 1500, chunkSize: 512 }),
    ).rejects.toThrow(/exceeds maximum allowed limit/);
  });

  it("PostgresDriver and MysqlDriver findCursor use keyset pagination instead of OFFSET for default sort", async () => {
    const pgQueries: { sql: string; params: unknown[] }[] = [];
    const mockPgPool = {
      query: async (sql: string, params: unknown[]) => {
        pgQueries.push({ sql, params });
        if (pgQueries.length === 1) {
          return {
            rows: Array.from({ length: 500 }, (_, i) => ({
              key: `k_${String(i).padStart(4, "0")}`,
              value: JSON.stringify({ i }),
            })),
          };
        }
        return { rows: [] };
      },
    } as any;

    const pgDriver = new PostgresDriver(mockPgPool, "kvdb_kv");
    const pgOut: string[] = [];
    for await (const row of pgDriver.findCursor(parseWhere({}))) {
      pgOut.push(row.key);
    }
    expect(pgOut).toHaveLength(500);
    expect(pgQueries).toHaveLength(2);
    expect(pgQueries[0]!.sql).not.toContain("OFFSET");
    expect(pgQueries[1]!.sql).toContain('"key" > $');
    expect(pgQueries[1]!.sql).not.toContain("OFFSET");

    const myQueries: { sql: string; params: unknown[] }[] = [];
    const mockMyPool = {
      query: async (sql: string, params: unknown[]) => {
        myQueries.push({ sql, params });
        if (myQueries.length === 1) {
          return [
            Array.from({ length: 500 }, (_, i) => ({
              key: `k_${String(i).padStart(4, "0")}`,
              value: JSON.stringify({ i }),
            })),
          ];
        }
        return [[]];
      },
    } as any;

    const myDriver = new MysqlDriver(mockMyPool, "kvdb_kv", false, false);
    const myOut: string[] = [];
    for await (const row of myDriver.findCursor(parseWhere({}))) {
      myOut.push(row.key);
    }
    expect(myOut).toHaveLength(500);
    expect(myQueries).toHaveLength(2);
    expect(myQueries[0]!.sql).not.toContain("OFFSET");
    expect(myQueries[1]!.sql).toContain("`key` > ?");
    expect(myQueries[1]!.sql).not.toContain("OFFSET");
  });
});
