import { describe, expect, it, vi } from "vitest";
import {
  BlobStorage,
  Cache,
  KVDB,
  KvdbConfigError,
  defineSchema,
} from "../../src/index.js";
import { PostgresDialect } from "../../src/drivers/postgres/dialect.js";
import { compileWhere } from "../../src/query/compiler.js";
import { buildMongoUniquePartialFilter } from "../../src/drivers/mongodb/mongo-schema-table.js";
import { MysqlSchemaTable } from "../../src/drivers/mysql/mysql-schema-table.js";
import { serialize } from "../../src/core/serializer.js";

describe("v2.0.0 Deep Optimization & Hardening", () => {
  it("casts known non-string PostgreSQL physical columns to text for string queries to avoid 22P02", () => {
    const dialect = new PostgresDialect("value", undefined, new Set(["age"]));
    const { sql, params } = compileWhere(
      {
        kind: "cmp",
        op: "$eq",
        path: { source: "age", sourceKind: "column", segments: [] },
        value: "abc",
      },
      dialect,
    );
    expect(sql).toContain('("age")::text = $1');
    expect(sql).toContain("FALSE");
    expect(params).toEqual(["abc"]);
  });

  it("rejects unique indexes on nullable MongoDB json keys instead of risking silent E11000", () => {
    expect(() =>
      buildMongoUniquePartialFilter(["meta"], {
        meta: { type: "json", nullable: true, index: { unique: true } },
      }),
    ).toThrow(KvdbConfigError);

    expect(
      buildMongoUniquePartialFilter(["meta"], {
        meta: { type: "json", nullable: false, index: { unique: true } },
      }),
    ).toBeUndefined();
  });

  it("verifies existing MySQL index definition on ER_DUP_KEYNAME mismatch vs match", async () => {
    const query = vi.fn(async (sql: string) => {
      if (sql.startsWith("CREATE ")) {
        const err = Object.assign(new Error("Duplicate key name"), {
          errno: 1061,
          code: "ER_DUP_KEYNAME",
        });
        throw err;
      }
      if (sql.includes("information_schema.statistics")) {
        return [[{ COLUMN_NAME: "other_col", NON_UNIQUE: 1, SEQ_IN_INDEX: 1 }]];
      }
      return [[]];
    });
    const tbl = new MysqlSchemaTable(
      { query } as unknown as ConstructorParameters<typeof MysqlSchemaTable>[0],
      "orders_mysql_idx",
      "orders_mysql_idx",
      {
        primaryKey: { name: "id", type: "integer" },
        keys: { tenantId: { type: "string" } },
      },
    );
    await expect(
      tbl.addIndex({ name: "idx_conflict", keys: ["tenantId"], unique: true }),
    ).rejects.toThrow(KvdbConfigError);

    // Matching definition succeeds idempotently
    query.mockImplementation(async (sql: string) => {
      if (sql.startsWith("CREATE ")) {
        throw Object.assign(new Error("Duplicate key name"), {
          errno: 1061,
          code: "ER_DUP_KEYNAME",
        });
      }
      if (sql.includes("information_schema.statistics")) {
        return [[{ COLUMN_NAME: "tenantId", NON_UNIQUE: 0, SEQ_IN_INDEX: 1 }]];
      }
      return [[]];
    });
    await expect(
      tbl.addIndex({ name: "idx_conflict", keys: ["tenantId"], unique: true }),
    ).resolves.toBeUndefined();
  });

  it("catches cyclic toJSON() on the first call with toJSON() in the error path", () => {
    let calls = 0;
    const cyclic = {
      toJSON() {
        calls += 1;
        return this;
      },
    };
    expect(() => serialize({ item: cyclic })).toThrow(/toJSON\(\)/);
    expect(calls).toBe(1);
  });

  it("enforces softDelete guard on getBlobMeta and rejects oversized chunks before yielding in getBlobStream", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const softTable = db.table("blobs_soft", { softDelete: true });
    await expect(BlobStorage.getBlobMeta(softTable, "a.bin")).rejects.toThrow();

    const table = db.table("blobs_oversize");
    const payload = Buffer.from("short");
    const meta = await BlobStorage.putBlob(table, "o.bin", payload);
    // Replace chunk 0 with larger data than meta.size
    await table.set(`_blob:o.bin:v:${meta.version}:chunk:0`, Buffer.from("much-larger-data").toString("base64"));

    const yielded: Buffer[] = [];
    await expect(async () => {
      for await (const chunk of BlobStorage.getBlobStream(table, "o.bin")) {
        yielded.push(chunk);
      }
    }).rejects.toThrow(/size exceeds manifest/);
    expect(yielded).toHaveLength(0);
  });

  it("rolls back Queue.schedule metadata when initial push() fails", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const q = db.queue<{ x: number }>("sched_rollback");
    vi.spyOn(q, "push").mockRejectedValueOnce(new Error("push boom"));

    await expect(q.schedule("daily", "0 0 * * *", { x: 1 })).rejects.toThrow("push boom");
    expect(await q.listScheduled()).toEqual([]);
  });

  it("does not emit completed or call ack when a Worker job finishes after shutdown timeout", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const q = db.queue<{ id: number }>("worker_late_finish");
    await q.push({ id: 1 });
    const ackSpy = vi.spyOn(q, "ack");
    const completed = vi.fn();

    let releaseJob!: () => void;
    const w = db.worker(
      q,
      async () => {
        await new Promise<void>((resolve) => {
          releaseJob = resolve;
        });
        return "late-result";
      },
      { concurrency: 1, pollIntervalMs: 15, shutdownTimeoutMs: 50 },
    );
    w.on("error", () => {});
    w.on("completed", completed);
    w.start();

    await new Promise((r) => setTimeout(r, 40));
    await w.close();
    releaseJob();
    await new Promise((r) => setTimeout(r, 40));

    expect(completed).not.toHaveBeenCalled();
    expect(ackSpy).not.toHaveBeenCalled();
  });

  it("normalizes trailing colon in Keyv.iterator(namespace)", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const t = db.table<string>("keyv_trailing_colon");
    await t.set("ns:1", "one");
    await t.set("ns::1", "double");
    await t.set("other:1", "two");

    const adapter = t.asKeyv();
    const entries: Array<[string, string]> = [];
    for await (const pair of adapter.iterator!("ns:")) {
      entries.push(pair);
    }
    expect(entries.sort((a, b) => a[0].localeCompare(b[0]))).toEqual([
      ["ns::1", "double"],
      ["ns:1", "one"],
    ]);
  });

  it("settles all Cache tiers in deleteMany() even when an earlier tier rejects", async () => {
    const deleteSecond = vi.fn().mockResolvedValue(1);
    const cache = new Cache({
      stores: [
        {
          get: async () => undefined,
          set: async () => {},
          delete: async () => false,
          deleteMany: async () => {
            throw new Error("tier1 down");
          },
          has: async () => false,
          clear: async () => {},
        },
        {
          get: async () => undefined,
          set: async () => {},
          delete: async () => false,
          deleteMany: deleteSecond,
          has: async () => false,
          clear: async () => {},
        },
      ],
    });
    await expect(cache.deleteMany(["a", "b"])).rejects.toThrow("tier1 down");
    expect(deleteSecond).toHaveBeenCalledWith(["a", "b"]);
  });

  it("clears stale nullable secondary keys when updateRecord writes over a soft-deleted row", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const schema = defineSchema({
      keys: {
        tag: { type: "string", nullable: true, index: true },
      },
    });
    const t = db.schemaTable<{ title: string }>("soft_update_rec", schema, {
      softDelete: true,
    });
    await t.set("r1", { title: "v1" }, { keys: { tag: "old-tag" } });
    await t.delete("r1");

    const updated = await t.updateRecord("r1", () => ({
      value: { title: "v2" },
    }));
    expect(updated.keys.tag).toBeNull();
  });

  it("preserves sequential commit order for same-key afterWrite hooks in a transaction", async () => {
    const events: Array<{ key: string; value: unknown }> = [];
    await using db = KVDB.open(":memory:", {
      autoBatch: false,
      plugins: [
        {
          name: "order-check",
          setup: (ctx) => {
            ctx.on("afterWrite", (payload) => {
              events.push({ key: payload.key, value: payload.value });
              return payload;
            });
          },
        },
      ],
    });
    const t = db.table<{ step: number }>("tx_hook_order");
    await db.transaction(async () => {
      await t.set("k", { step: 1 });
      await t.set("k", { step: 2 });
      await t.set("k", { step: 3 });
    });
    expect(events).toEqual([
      { key: "k", value: { step: 1 } },
      { key: "k", value: { step: 2 } },
      { key: "k", value: { step: 3 } },
    ]);
  });

  it("computes tighter retryAfterMs when previous-window sliding decay suffices", async () => {
    await using db = KVDB.open(":memory:", { autoBatch: false });
    const windowMs = 10_000;
    const limiter = db.rateLimiter({ limit: 10, windowMs, prefix: "decay" });

    // Seed previous window = 10, current window = 0
    const now = 105_000; // halfway into window [100_000, 110_000) -> weight = 0.5 -> current = 5
    vi.useFakeTimers();
    vi.setSystemTime(now);
    try {
      const prevKey = `decay:u1:${windowMs}:90000`;
      const internal = (limiter as unknown as { table: { set: (k: string, v: number) => Promise<void> } }).table;
      await internal.set(prevKey, 10);

      // Consuming 6 tokens at weight 0.5 needs 5 + 6 = 11 > 10; waiting only 1s reduces prev contribution from 5 to 4
      const res = await limiter.consume("u1", 6);
      expect(res.allowed).toBe(false);
      expect(res.retryAfterMs).toBe(1000);
      expect(res.retryAfterMs).toBeLessThan(res.resetMs);
    } finally {
      vi.useRealTimers();
    }
  });
});
