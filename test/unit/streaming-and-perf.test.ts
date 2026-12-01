import { describe, it, expect, beforeEach, afterEach } from "vitest";
import { KVDB } from "../../src/core/kvdb.js";
import { serialize, serializeFast, deserialize } from "../../src/core/serializer.js";
import { KvdbSerializationError } from "../../src/core/errors.js";

describe("Streaming Cursors & Performance Optimizations (TASK-041)", () => {
  let db: KVDB;

  beforeEach(() => {
    db = new KVDB({ driver: "sqlite", url: ":memory:" });
  });

  afterEach(async () => {
    await db.close();
  });

  describe("1. Table.findCursor & findRecordsCursor Streaming Iteration", () => {
    it("streams matching entries with constant memory via findCursor", async () => {
      const table = db.table<{ score: number }>("users_stream");
      for (let i = 1; i <= 20; i++) {
        await table.set(`user:${i}`, { score: i * 10 });
      }

      const collected: Array<{ key: string; value: { score: number } }> = [];
      for await (const row of table.findCursor({
        where: { score: { $gte: 150 } },
        sort: [{ path: "score", direction: "desc" }],
      })) {
        collected.push(row);
      }

      expect(collected).toHaveLength(6);
      expect(collected[0]?.key).toBe("user:20");
      expect(collected[0]?.value.score).toBe(200);
      expect(collected[5]?.key).toBe("user:15");
      expect(collected[5]?.value.score).toBe(150);
    });

    it("supports early loop termination without leaking prepared statements", async () => {
      const table = db.table<{ score: number }>("users_early_break");
      for (let i = 1; i <= 50; i++) {
        await table.set(`user:${i}`, { score: i });
      }

      let count = 0;
      for await (const _row of table.findCursor()) {
        count++;
        if (count === 5) break; // Early loop break
      }
      expect(count).toBe(5);

      // Verify table continues functioning normally after interrupted iteration
      const item = await table.get("user:1");
      expect(item?.score).toBe(1);
    });

    it("streams schema table records with physical indexes via findRecordsCursor", async () => {
      const orders = db.table("orders_stream", {
        schema: {
          primaryKey: { name: "orderId", type: "string" },
          keys: {
            customerId: { type: "string", index: true },
            total: { type: "integer", index: true },
          },
        },
      });

      await orders.set("ord_1", { item: "Book" }, { keys: { customerId: "c1", total: 50 } });
      await orders.set("ord_2", { item: "Laptop" }, { keys: { customerId: "c2", total: 1200 } });
      await orders.set("ord_3", { item: "Pen" }, { keys: { customerId: "c1", total: 10 } });

      const streamed: Array<{ key: string; total: number }> = [];
      for await (const rec of orders.findRecordsCursor({
        where: { customerId: { $eq: "c1" } },
        sort: [{ path: "total", direction: "desc" }],
      })) {
        streamed.push({ key: String(rec.key), total: Number(rec.columns.total) });
      }

      expect(streamed).toEqual([
        { key: "ord_1", total: 50 },
        { key: "ord_3", total: 10 },
      ]);
    });

    it("filters soft-deleted records in streaming cursors", async () => {
      const table = db.table<{ name: string }>("soft_del_stream", {
        softDelete: true,
      });

      await table.set("active1", { name: "Active One" });
      await table.set("deleted1", { name: "To Delete" });
      await table.set("active2", { name: "Active Two" });

      await table.delete("deleted1");

      const activeList: string[] = [];
      for await (const row of table.findCursor()) {
        activeList.push(row.key);
      }
      expect(activeList).toEqual(["active1", "active2"]);

      // Include deleted
      const allList: string[] = [];
      for await (const row of table.findCursor({ includeDeleted: true })) {
        allList.push(row.key);
      }
      expect(allList).toContain("deleted1");
    });
  });

  describe("2. High-Speed Serialization Fast-Path (serializeFast)", () => {
    it("skips recursive key sorting in fast-path while producing valid JSON", () => {
      const obj = { z: 1, a: 2, m: 3 };
      const fast = serializeFast(obj);
      expect(deserialize(fast)).toEqual(obj);
    });

    it("enforces safety guards (depth, cycles, non-finite, prototype pollution) in fast path", () => {
      // Prototype keys stripped
      const payload = JSON.parse('{"name":"Alice","__proto__":{"bad":true},"constructor":{"evil":true}}');
      const serialized = serializeFast(payload);
      expect(serialized).not.toContain("__proto__");
      expect(serialized).not.toContain("constructor");

      // Cycles throw KvdbSerializationError
      const cycle: Record<string, unknown> = {};
      cycle.self = cycle;
      expect(() => serializeFast(cycle)).toThrow(KvdbSerializationError);

      // Non-finite numbers throw KvdbSerializationError
      expect(() => serializeFast({ num: NaN })).toThrow(KvdbSerializationError);
      expect(() => serializeFast({ num: Infinity })).toThrow(KvdbSerializationError);
    });

    it("supports canonical option in serialize function", () => {
      const obj = { b: 2, a: 1 };
      expect(serialize(obj, { canonical: true })).toBe('{"a":1,"b":2}');
      const fast = serialize(obj, { canonical: false });
      expect(deserialize(fast)).toEqual(obj);
    });
  });
});
