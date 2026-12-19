import { afterEach, describe, expect, it } from "vitest";
import {
  KVDB,
  defineSchema,
  KvdbConflictError,
  KvdbSchemaError,
} from "../../src/index.js";

describe("TASK-068~070: Multi-Key Auto-Sync, Path Extraction & insert()", () => {
  const dbs: KVDB[] = [];

  afterEach(async () => {
    while (dbs.length > 0) {
      await dbs.pop()!.close().catch(() => {});
    }
  });

  it("automatically extracts and syncs search keys across set, setMany, patch, update, and updateWhere", async () => {
    const orderSchema = defineSchema({
      keys: {
        status: { type: "string", index: true },
        city: { type: "string", path: "shipping.city", index: true },
        priority: { type: "integer", nullable: true },
      },
    });

    interface OrderDoc {
      status: string;
      amount: number;
      shipping: { city: string; zip: string };
      priority?: number;
      notes?: string;
    }

    const db = KVDB.open(":memory:");
    dbs.push(db);
    const orders = db.schemaTable<OrderDoc>("orders", orderSchema);

    // 1. set() without explicit options.keys extracts status & nested shipping.city automatically
    await orders.set("ord-1", {
      status: "pending",
      amount: 120,
      shipping: { city: "Shanghai", zip: "200000" },
      priority: 1,
    });

    const r1 = await orders.getRecord("ord-1");
    expect(r1?.columns).toEqual({
      status: "pending",
      city: "Shanghai",
      priority: 1,
    });

    // Query hits physical columns directly
    const byCity = await orders.findOne({ where: { city: "Shanghai" } });
    expect(byCity?.key).toBe("ord-1");

    // 2. patch() updates value AND re-syncs secondary index columns automatically
    await orders.patch("ord-1", {
      status: "paid",
      shipping: { city: "Beijing", zip: "100000" },
    });

    expect(await orders.findOne({ where: { city: "Shanghai" } })).toBeUndefined();
    const paidInBeijing = await orders.findOneRecord({
      where: { status: "paid", city: "Beijing" },
    });
    expect(paidInBeijing?.key).toBe("ord-1");
    expect(paidInBeijing?.columns.status).toBe("paid");
    expect(paidInBeijing?.columns.city).toBe("Beijing");
    expect(paidInBeijing?.columns.priority).toBe(1);

    // 3. setMany() extracts keys per item while still giving explicit keys top priority
    await orders.setMany([
      {
        key: "ord-2",
        value: {
          status: "pending",
          amount: 50,
          shipping: { city: "Shenzhen", zip: "518000" },
        },
      },
      {
        key: "ord-3",
        value: {
          status: "pending",
          amount: 75,
          shipping: { city: "Hangzhou", zip: "310000" },
        },
        keys: { status: "vip-override" },
      },
    ]);

    expect((await orders.getRecord("ord-2"))?.columns.city).toBe("Shenzhen");
    expect((await orders.getRecord("ord-3"))?.columns.status).toBe("vip-override");
    expect((await orders.getRecord("ord-3"))?.columns.city).toBe("Hangzhou");

    // 4. updateWhere() updates value & syncs status column in batches
    const updatedCount = await orders.updateWhere(
      { status: "pending" },
      (curr) => ({ ...curr, status: "cancelled" }),
    );
    expect(updatedCount).toBe(1);
    expect((await orders.getRecord("ord-2"))?.columns.status).toBe("cancelled");

    // 5. Explicit autoSyncKeys: false disables extraction when caller strictly separates payload
    await expect(
      orders.set(
        "ord-4",
        {
          status: "draft",
          amount: 10,
          shipping: { city: "Chengdu", zip: "610000" },
        },
        { autoSyncKeys: false, keys: { status: "manual-only" } },
      ),
    ).resolves.toBeUndefined();
    const r4 = await orders.getRecord("ord-4");
    expect(r4?.columns.status).toBe("manual-only");
    expect(r4?.columns.city).toBeNull();
  });

  it("supports autoSync under autoBatch=true (coalescing pending updates) and rejects invalid extraction paths", async () => {
    const schema = defineSchema({
      keys: {
        role: { type: "string", index: true },
        score: { type: "integer" },
      },
    });

    const badSchema = defineSchema({
      keys: {
        bad: { type: "string", path: "nested.__proto__" },
      },
    });

    const db = KVDB.open({
      driver: "sqlite",
      url: ":memory:",
      autoBatch: { maxBatchSize: 10, maxWaitMs: 50 },
    });
    dbs.push(db);

    const badTbl = db.schemaTable("bad_tbl", badSchema);
    await expect(badTbl.set("k1", { bad: "x" })).rejects.toThrow(KvdbSchemaError);

    const users = db.schemaTable<{ role: string; score: number }>("users_batch", schema);
    await users.set("u1", { role: "guest", score: 10 });
    // Pending patch in writeBatcher coalesces & re-syncs extracted columns
    await users.patch("u1", { role: "admin", score: 99 });
    await users.flush();

    const rec = await users.getRecord("u1");
    expect(rec?.columns).toEqual({ role: "admin", score: 99 });
    expect((await users.findOne({ where: { role: "admin", score: 99 } }))?.key).toBe("u1");

    // Wrong extracted type fails eagerly with KvdbSchemaError
    await expect(
      users.set("u-bad", { role: "user", score: 12.5 }),
    ).rejects.toThrow(KvdbSchemaError);
  });

  it("supports insert() with UUID generation, value primary key extraction, and conflict protection", async () => {
    const logSchema = defineSchema({
      keys: {
        level: { type: "string", index: true },
      },
    });

    const intPkSchema = defineSchema({
      primaryKey: { name: "blockNumber", type: "integer" },
      keys: {
        chain: { type: "string", index: true },
      },
    });

    const db = KVDB.open(":memory:");
    dbs.push(db);

    const logs = db.schemaTable<{ level: string; msg: string }>("logs", logSchema);
    const ins1 = await logs.insert({ level: "info", msg: "boot" });
    expect(typeof ins1.key).toBe("string");
    expect(ins1.columns.level).toBe("info");
    expect((await logs.findOneRecord({ where: { level: "info" } }))?.key).toBe(ins1.key);

    await expect(logs.insert({ level: "warn", msg: "dup" }, { key: ins1.key })).rejects.toThrow(
      KvdbConflictError,
    );

    const blocks = db.schemaTable<{ blockNumber?: number; chain: string; txs: number }>(
      "blocks",
      intPkSchema,
    );
    const b1 = await blocks.insert({ blockNumber: 1001, chain: "eth", txs: 12 });
    expect(b1.key).toBe(1001);
    expect(b1.columns.chain).toBe("eth");

    await expect(blocks.insert({ chain: "eth", txs: 5 })).rejects.toThrow(KvdbSchemaError);
    await expect(blocks.insert({ blockNumber: 1001, chain: "eth", txs: 99 })).rejects.toThrow(
      KvdbConflictError,
    );
  });

  it("preserves plaintext auto-extracted search keys when a beforeWrite hook encrypts/wraps payload and guards NaN options", async () => {
    const schema = defineSchema({
      keys: {
        role: { type: "string", index: true },
      },
    });

    const db = KVDB.open({
      driver: "sqlite",
      url: ":memory:",
      plugins: [
        {
          name: "encrypt-wrap",
          setup(ctx) {
            ctx.on("beforeWrite", (payload) => ({
              ...payload,
              value: { __enc: Buffer.from(JSON.stringify(payload.value)).toString("base64") } as any,
            }));
            ctx.on("afterRead", (payload) => {
              if (
                payload.value &&
                typeof payload.value === "object" &&
                "__enc" in (payload.value as any)
              ) {
                return {
                  ...payload,
                  value: JSON.parse(
                    Buffer.from(String((payload.value as any).__enc), "base64").toString("utf8"),
                  ),
                };
              }
              return payload;
            });
          },
        },
      ],
    });
    dbs.push(db);

    const secrets = db.schemaTable<{ role: string; secret: string }>("secrets", schema);
    await secrets.set("s1", { role: "admin", secret: "top-secret" });
    await secrets.setMany([{ key: "s2", value: { role: "member", secret: "hidden" } }]);

    const found = await secrets.findOne({ where: { role: "admin" } });
    expect(found?.key).toBe("s1");
    expect(found?.value).toEqual({ role: "admin", secret: "top-secret" });

    // NaN concurrency / batchSize must fall back cleanly instead of stalling or dropping work
    const plainDb = KVDB.open(":memory:");
    dbs.push(plainDb);
    const plain = plainDb.schemaTable<{ role: string; secret: string }>("plain_nan", schema);
    await plain.set("p1", { role: "user", secret: "v1" });
    const res = await plain.updateMany(
      [{ key: "p1", patch: { secret: "rotated" } }],
      { concurrency: Number.NaN },
    );
    expect(res[0]?.secret).toBe("rotated");
    expect(await plain.updateWhere({ role: "user" }, (c) => ({ ...c, secret: "batch-ok" }), { batchSize: Number.NaN })).toBe(1);
    expect((await plain.get("p1"))?.secret).toBe("batch-ok");
  });
});
