import { describe, expect, it, vi } from "vitest";
import { KVDB } from "../../src/core/kvdb.js";
import { SqliteCacheStore } from "../../src/cache/stores/sqlite-store.js";
import { MysqlDriverFactory, MysqlDriver } from "../../src/drivers/mysql/mysql-driver.js";
import { PostgresDriver } from "../../src/drivers/postgres/postgres-driver.js";
import { RedisDriver } from "../../src/drivers/redis/redis-driver.js";
import { SqliteDialect } from "../../src/drivers/sqlite/dialect.js";
import { MetricsCollector } from "../../src/metrics/metrics.js";
import { parsePath } from "../../src/query/parser.js";

describe("TASK-045: DB Compatibility, Streaming Cursors & Metrics", () => {
  it("MysqlDriverFactory detects MySQL 8.4/9.x row alias syntax and skips MariaDB", async () => {
    const queries: string[] = [];
    const mockPool9 = {
      query: vi.fn(async (sql: string) => {
        queries.push(sql);
        if (sql.includes("SELECT VERSION()")) {
          return [[{ v: "9.1.0" }], []];
        }
        return [{ affectedRows: 1 }, []];
      }),
      end: vi.fn(async () => {}),
    } as any;

    const factory = new MysqlDriverFactory({ url: "mysql://u:p@localhost:3306/db", pool: mockPool9 });
    const drv = await factory.connect();
    await drv.set("k1", '{"a":1}');
    const upsertSql = queries.find((q) => q.includes("ON DUPLICATE KEY UPDATE"))!;
    expect(upsertSql).toContain("AS `new_row`");
    expect(upsertSql).toContain("`new_row`.`value`");
    expect(upsertSql).not.toContain("VALUES(`value`)");

    const mariaQueries: string[] = [];
    const mockPoolMaria = {
      query: vi.fn(async (sql: string) => {
        mariaQueries.push(sql);
        if (sql.includes("SELECT VERSION()")) {
          return [[{ v: "11.4.2-MariaDB" }], []];
        }
        return [{ affectedRows: 1 }, []];
      }),
      end: vi.fn(async () => {}),
    } as any;
    const mariaDrv = await new MysqlDriverFactory({ pool: mockPoolMaria }).connect();
    await mariaDrv.set("k1", '{"a":1}');
    const mariaSql = mariaQueries.find((q) => q.includes("ON DUPLICATE KEY UPDATE"))!;
    expect(mariaSql).toContain("VALUES(`value`)");
    expect(mariaSql).not.toContain("AS `new_row`");

    // MysqlDriver findCursor streams paginated batches
    let calls = 0;
    const cursorPool = {
      query: vi.fn(async () => {
        calls++;
        if (calls === 1) return [[{ key: "k1", value: '"a"' }], []];
        return [[], []];
      }),
    } as any;
    const cDrv = new MysqlDriver(cursorPool, "kvdb_kv");
    const streamed: any[] = [];
    for await (const row of cDrv.findCursor({ kind: "true" })) {
      streamed.push(row);
    }
    expect(streamed).toEqual([{ key: "k1", value: '"a"' }]);
  });

  it("PostgresDriver runs advisory xact lock when pool.connect is present and preserves JSONB string scalars", async () => {
    const clientQueries: string[] = [];
    const mockClient = {
      query: vi.fn(async (sql: string, params?: unknown[]) => {
        clientQueries.push(sql);
        if (sql.includes("SELECT schema_json FROM kvdb_schema_registry")) {
          return { rows: [], rowCount: 0 };
        }
        void params;
        return { rows: [], rowCount: 0 };
      }),
      release: vi.fn(),
    };
    const mockPool = {
      connect: vi.fn(async () => mockClient),
      query: vi.fn(async (sql: string) => {
        if (sql.includes("SELECT * FROM")) {
          return {
            rows: [
              {
                id: "1",
                meta: "123", // String scalar returned directly by node-postgres from JSONB
                obj: { ok: true },
                value: '"v"',
                expires_at: null,
              },
            ],
            rowCount: 1,
          };
        }
        return { rows: [], rowCount: 0 };
      }),
      end: vi.fn(async () => {}),
    } as any;

    const drv = new PostgresDriver(mockPool, "kvdb_kv");
    const tbl = (await drv.openSchemaTable!("items", {
      primaryKey: { name: "id", type: "string" },
      keys: {
        meta: { type: "json" },
        obj: { type: "json" },
      },
    }))!;
    expect(clientQueries.some((q) => q.includes("pg_advisory_xact_lock"))).toBe(true);

    const rec = await tbl.getRecord("1");
    expect(rec?.columns.meta).toBe("123"); // Not coerced into number 123
    expect(rec?.columns.obj).toEqual({ ok: true });
  });

  it("RedisDriver handles sub-ms TTL, getMany PTTL preservation, and early-stop findCursor", async () => {
    const store = new Map<string, { val: string; px?: number }>();
    let scanCalls = 0;
    const mockRedis = {
      set: vi.fn(async (k: string, v: string, _mode?: string, px?: number) => {
        store.set(k, { val: v, px });
        return "OK";
      }),
      del: vi.fn(async (...keys: string[]) => {
        let count = 0;
        for (const k of keys) if (store.delete(k)) count++;
        return count;
      }),
      mget: vi.fn(async (keys: string[]) => keys.map((k) => store.get(k)?.val ?? null)),
      pipeline: vi.fn(() => {
        const ops: Array<() => [null, unknown]> = [];
        const pipe: any = {
          pttl: (k: string) => {
            ops.push(() => [null, store.get(k)?.px ?? -1]);
            return pipe;
          },
          set: (k: string, v: string, _mode?: string, px?: number) => {
            ops.push(() => {
              store.set(k, { val: v, px });
              return [null, "OK"];
            });
            return pipe;
          },
          del: (k: string) => {
            ops.push(() => [null, store.delete(k) ? 1 : 0]);
            return pipe;
          },
          exec: async () => ops.map((fn) => fn()),
        };
        return pipe;
      }),
      scan: vi.fn(async (cursor: string) => {
        scanCalls++;
        if (cursor === "0") return ["1", ["ns:k1", "ns:k2"]];
        return ["0", ["ns:k3", "ns:k4"]];
      }),
    } as any;

    const drv = new RedisDriver(mockRedis, "ns:");
    await drv.set("subms", '"v"', 0.4);
    expect(store.get("ns:subms")?.px).toBe(1);
    await drv.set("zero", '"v"', 0);
    expect(store.has("ns:zero")).toBe(false);

    await drv.setMany([
      { key: "k1", value: JSON.stringify({ ok: true }), ttlMs: 5000 },
      { key: "k2", value: JSON.stringify({ ok: true }), ttlMs: 5000 },
      { key: "k3", value: JSON.stringify({ ok: true }) },
      { key: "k4", value: JSON.stringify({ ok: true }) },
    ]);

    const got = await drv.getMany(["k1", "missing"]);
    expect(got[0]?.expiresAt).toBeGreaterThan(Date.now());
    expect(got[1]).toBeUndefined();

    // Unsorted findCursor with limit: 1 stops after first SCAN batch
    scanCalls = 0;
    const found: any[] = [];
    for await (const entry of drv.findCursor({ kind: "true" }, { limit: 1 })) {
      found.push(entry);
    }
    expect(found).toHaveLength(1);
    expect(scanCalls).toBe(1);
  });

  it("SqliteDialect quotes hyphenated JSON path segments and SqliteCacheStore.purgeExpired removes expired rows", () => {
    const dialect = new SqliteDialect("value");
    expect(dialect.scalarAt(parsePath("user-meta.first-name"))).toBe(
      `json_extract(value, '$."user-meta"."first-name"')`,
    );

    const sq = new SqliteCacheStore({ file: ":memory:" });
    sq.set("live", '"a"', 60_000);
    sq.set("k_exp", '"b"', 10);
    // Insert already-expired row directly to verify purgeExpired
    (sq as any).database
      .prepare(`INSERT INTO "kvdb_cache" (key, value, expires_at) VALUES (?, ?, ?)`)
      .run("dead", '"c"', Date.now() - 100);
    expect(sq.purgeExpired()).toBe(1);
    expect(sq.get("dead")).toBeUndefined();
    expect(sq.get("live")).toBeDefined();
    sq.close();
  });

  it("MetricsCollector ring buffer handles >1000 samples, ignores NaN/Infinity, and LockManager records lock stats", async () => {
    const collector = new MetricsCollector();
    collector.recordRead(Number.NaN);
    collector.recordRead(Number.POSITIVE_INFINITY);
    collector.recordRead(-5);
    expect(collector.getMetrics().latency.maxMs).toBe(0);

    for (let i = 1; i <= 1500; i++) {
      collector.recordWrite(i);
    }
    const stats = collector.getMetrics();
    expect(stats.writes).toBe(1500);
    expect(stats.latency.maxMs).toBe(1500);
    expect(stats.latency.avgMs).toBeGreaterThan(900);

    const db = new KVDB({ driver: "sqlite", url: ":memory:" });
    const h1 = await db.acquireLock("r1", { ttlMs: 5000, autoHeartbeat: false });
    expect(h1).not.toBeNull();
    const h2 = await db.acquireLock("r1", { waitTimeoutMs: 40, retryIntervalMs: 10 });
    expect(h2).toBeNull();
    await h1!.release();
    const m = db.metrics.getMetrics();
    expect(m.locksAcquired).toBe(1);
    expect(m.locksContended).toBeGreaterThanOrEqual(1);
    await db.close();
  });
});
