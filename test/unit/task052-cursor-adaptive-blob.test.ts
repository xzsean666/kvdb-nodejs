import { describe, it, expect, afterEach } from "vitest";
import { Readable } from "node:stream";
import { KVDB } from "../../src/core/kvdb.js";
import { WriteBatcher } from "../../src/core/batcher.js";
import { BlobStorage } from "../../src/blob/blob.js";
import { buildSingleSortKeysetClause } from "../../src/drivers/shared/schema-helpers.js";
import { PostgresDriver } from "../../src/drivers/postgres/postgres-driver.js";
import { parseFindOptions, parseWhere } from "../../src/query/parser.js";

describe("TASK-052: Sorted Keyset Cursor, Adaptive WriteBatcher & Blob Pipeline", () => {
  const dbs: KVDB[] = [];
  afterEach(async () => {
    while (dbs.length > 0) {
      await dbs.pop()!.close();
    }
  });

  it("builds NULL-safe single-column keyset cursor predicates for PostgreSQL and MySQL", () => {
    const pgAscParams: unknown[] = [];
    const pgAscSql = buildSingleSortKeysetClause({
      dialect: "postgres",
      sortExpr: `((value)::jsonb #>> '{score}')`,
      pkExpr: `"key"`,
      direction: "asc",
      lastSortVal: "50",
      lastPk: "k1",
      params: pgAscParams,
    });
    expect(pgAscSql).toContain("> $1");
    expect(pgAscSql).toContain("IS NULL");
    expect(pgAscSql).toContain(`"key" > $2`);
    expect(pgAscParams).toEqual(["50", "k1"]);

    const pgDescNullParams: unknown[] = [];
    const pgDescNullSql = buildSingleSortKeysetClause({
      dialect: "postgres",
      sortExpr: `"score"`,
      pkExpr: `"id"`,
      direction: "desc",
      lastSortVal: null,
      lastPk: 7,
      params: pgDescNullParams,
    });
    expect(pgDescNullSql).toContain("IS NULL AND");
    expect(pgDescNullSql).toContain("IS NOT NULL");
    expect(pgDescNullParams).toEqual([7]);

    const myDescParams: unknown[] = [];
    const myDescSql = buildSingleSortKeysetClause({
      dialect: "mysql",
      sortExpr: "col",
      pkExpr: "`key`",
      direction: "desc",
      lastSortVal: 99,
      lastPk: "u2",
      params: myDescParams,
    });
    expect(myDescSql).toContain("< ?");
    expect(myDescSql).toContain("IS NULL");
    expect(myDescParams).toEqual([99, 99, "u2"]);
  });

  it("PostgresDriver.findCursor uses single-sort keyset cursor without OFFSET", async () => {
    const executedSql: string[] = [];
    const fakePool = {
      async query(sql: string) {
        executedSql.push(sql);
        if (executedSql.length === 1) {
          return {
            rows: [
              { key: "k1", value: '{"score":"90"}', _sort_val: "90" },
              { key: "k2", value: '{"score":"80"}', _sort_val: "80" },
            ],
          };
        }
        return { rows: [] };
      },
      async end() {},
    } as any;

    const driver = new PostgresDriver(fakePool, "kvdb_kv");
    const opts = parseFindOptions({ sort: [{ path: "score", direction: "desc" }] });
    const rows: string[] = [];
    for await (const entry of driver.findCursor(parseWhere({}), opts)) {
      rows.push(entry.key);
    }

    expect(rows).toEqual(["k1", "k2"]);
    expect(executedSql[0]).not.toContain("OFFSET");
    expect(executedSql[0]).toContain('AS "_sort_val"');
    expect(executedSql[0]).toContain(`"key" ASC LIMIT`);
  });

  it("WriteBatcher({ adaptive: true }) flushes sparse writes on microtask while coalescing same-turn bursts", async () => {
    const flushes: Array<{ keys: (string | number)[]; values: unknown[] }> = [];
    const batcher = new WriteBatcher<number>(
      async (payload) => {
        flushes.push({
          keys: payload.sets.map((s) => s.key),
          values: payload.sets.map((s) => s.value),
        });
      },
      { maxBatchSize: 50, maxWaitMs: 500, adaptive: true },
    );

    const start = Date.now();
    await Promise.all([
      batcher.enqueue({ key: "k1", value: 1 }),
      batcher.enqueue({ key: "k1", value: 2 }),
      batcher.enqueue({ key: "k2", value: 10 }),
    ]);
    const elapsedMs = Date.now() - start;

    expect(elapsedMs).toBeLessThan(200);
    expect(flushes).toHaveLength(1);
    expect(flushes[0]!.keys).toEqual(["k1", "k2"]);
    expect(flushes[0]!.values).toEqual([2, 10]);
  });

  it("BlobStorage putBlobStream & getBlobStream pipeline multi-chunk streams with byte-exact integrity", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:", autoBatch: false });
    dbs.push(db);
    const table = db.table("blobs_pipe");

    const parts = Array.from({ length: 12 }, (_, i) =>
      Buffer.from(`chunk-${i}-`.repeat(200), "utf8"),
    );
    const expected = Buffer.concat(parts);
    const sourceStream = Readable.from(parts);

    const meta = await BlobStorage.putBlobStream(table, "big.bin", sourceStream, {
      chunkSize: 512,
      contentType: "application/octet-stream",
    });

    expect(meta.size).toBe(expected.length);
    expect(meta.totalChunks).toBeGreaterThan(5);

    const streamedBack: Buffer[] = [];
    for await (const chunk of BlobStorage.getBlobStream(table, "big.bin")) {
      streamedBack.push(chunk);
    }
    expect(Buffer.concat(streamedBack).equals(expected)).toBe(true);
  });
});
