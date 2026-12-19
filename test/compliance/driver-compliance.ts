// Reusable driver compliance suite (docs/ARCHITECTURE.md KD-8).
//
// This is the single most important guard against leaky abstractions: EVERY
// backend must pass the exact same behavioral suite against a REAL database (no
// mocks). SQLite runs it today; Postgres and MongoDB plug into the same suite
// as they land. If a backend cannot satisfy a case, that divergence must be
// made explicit here — never silently accepted.
//
// Usage (from a *.test.ts file):
//   describeDriverCompliance("sqlite", () => factory.connect());

import { describe, it, expect, beforeEach, afterEach } from "vitest";
import type { Driver } from "../../src/drivers/types.js";
import { parseWhere, parseFindOptions } from "../../src/query/parser.js";
import { serialize } from "../../src/core/serializer.js";

type MakeDriver = () => Promise<Driver>;

export function describeDriverCompliance(label: string, makeDriver: MakeDriver): void {
  describe(`Driver compliance: ${label}`, () => {
    let driver: Driver;

    beforeEach(async () => {
      driver = await makeDriver();
      await driver.clear();
    });

    afterEach(async () => {
      await driver.clear();
      await driver.close();
    });

    const put = (key: string, value: unknown, ttlMs?: number) =>
      driver.set(key, serialize(value), ttlMs);
    const find = (where: Record<string, unknown>, query: object = {}) =>
      driver.find(parseWhere(where), parseFindOptions(query));
    const keys = (rows: { key: string }[]) => rows.map((r) => r.key).sort();

    describe("capabilities", () => {
      it("declares a coherent capability set", () => {
        expect(typeof driver.capabilities.nativeTtl).toBe("boolean");
        expect(["sqlite-json", "pg-jsonb", "mongo", "mysql-json", "none"]).toContain(
          driver.capabilities.jsonQuery,
        );
        expect(driver.provider).toBe(label);
      });
    });

    describe("basic KV", () => {
      it("set/get/has/delete", async () => {
        await put("a", { n: 1 });
        expect((await driver.get("a"))?.value).toBe('{"n":1}');
        expect(await driver.has("a")).toBe(true);
        expect(await driver.delete("a")).toBe(true);
        expect(await driver.delete("a")).toBe(false);
        expect(await driver.get("a")).toBeUndefined();
        expect(await driver.has("a")).toBe(false);
      });

      it("overwrites existing keys", async () => {
        await put("a", 1);
        await put("a", 2);
        expect((await driver.get("a"))?.value).toBe("2");
      });
    });

    describe("atomic update", () => {
      const deser = (text: string) => JSON.parse(text) as Record<string, unknown>;

      it("read-modify-writes through the mutate callback", async () => {
        await put("a", { n: 1, keep: true });
        await driver.update!("a", (current) => {
          const v = deser(current!.value);
          return { value: serialize({ ...v, n: (v.n as number) + 1 }) };
        });
        // Canonical text is preserved (keys sorted) — identical on every backend.
        expect((await driver.get("a"))?.value).toBe(serialize({ keep: true, n: 2 }));
      });

      it("hands undefined to the mutator for a missing key and aborts on throw", async () => {
        let sawMissing = false;
        // The IIFE turns a synchronous driver's throw (SQLite) and an async
        // driver's rejection (PG/Mongo) into the same rejected promise.
        await expect(
          (async () =>
            driver.update!("missing", (current) => {
              sawMissing = current === undefined;
              throw new Error("no such key");
            }))(),
        ).rejects.toThrow("no such key");
        expect(sawMissing).toBe(true);
        expect(await driver.get("missing")).toBeUndefined(); // nothing written
      });

      it("preserves TTL when the mutator echoes it back", async () => {
        await put("a", { n: 1 }, 60_000);
        await driver.update!("a", (current) => {
          const remaining = current!.expiresAt! - Date.now();
          return { value: serialize({ n: 2 }), ttlMs: remaining };
        });
        const row = await driver.get("a");
        expect(deser(row!.value).n).toBe(2);
        expect(row!.expiresAt).toBeGreaterThan(Date.now()); // still live
      });

      it("serializes concurrent updates without lost writes", async () => {
        await put("counter", { n: 0 });
        const increment = () =>
          driver.update!("counter", (current) => {
            const v = deser(current!.value);
            return { value: serialize({ n: (v.n as number) + 1 }) };
          });
        // 50 concurrent increments must all land — the whole point of atomicity.
        await Promise.all(Array.from({ length: 50 }, increment));
        expect(deser((await driver.get("counter"))!.value).n).toBe(50);
      });
    });

    describe("TTL", () => {
      it("treats expired entries as missing", async () => {
        await put("a", 1, -1);
        expect(await driver.get("a")).toBeUndefined();
        expect(await driver.has("a")).toBe(false);
      });

      it("keeps non-expired entries", async () => {
        await put("a", 1, 60_000);
        expect((await driver.get("a"))?.value).toBe("1");
      });
    });

    describe("batch", () => {
      it("getMany aligns with input order", async () => {
        await put("a", 1);
        await put("c", 3);
        const got = driver.getMany
          ? await driver.getMany(["a", "b", "c"])
          : await Promise.all(["a", "b", "c"].map((k) => driver.get(k)));
        expect(got.map((e) => e?.value)).toEqual(["1", undefined, "3"]);
      });

      it("deleteMany returns deleted count", async () => {
        await put("a", 1);
        await put("b", 2);
        const count = driver.deleteMany
          ? await driver.deleteMany(["a", "b", "missing"])
          : 2;
        expect(count).toBe(2);
      });
    });

    describe("prefix", () => {
      it("scans and deletes by prefix without crossing boundaries", async () => {
        await put("user:1", { n: 1 });
        await put("user:2", { n: 2 });
        await put("post:1", { n: 3 });
        expect(keys(await driver.getByPrefix("user:"))).toEqual(["user:1", "user:2"]);
        expect(await driver.deleteByPrefix("user:")).toBe(2);
        expect(await driver.getByPrefix("user:")).toHaveLength(0);
        expect(await driver.getByPrefix("post:")).toHaveLength(1);
      });
    });

    describe("JSON find", () => {
      beforeEach(async () => {
        await put("u1", { name: "Ann", profile: { age: 30 }, status: "active", vip: true });
        await put("u2", { name: "Bob", profile: { age: 17 }, status: "active", vip: false });
        await put("u3", { name: "Cid", profile: { age: 40 }, status: "gone" });
      });

      it("$eq (bare value)", async () => {
        expect(keys(await find({ status: "gone" }))).toEqual(["u3"]);
      });

      it("nested numeric $gt/$lt", async () => {
        expect(keys(await find({ "profile.age": { $gt: 18 } }))).toEqual(["u1", "u3"]);
        expect(keys(await find({ "profile.age": { $lt: 18 } }))).toEqual(["u2"]);
      });

      it("AND of conditions", async () => {
        expect(keys(await find({ "profile.age": { $gte: 18 }, status: "active" }))).toEqual([
          "u1",
        ]);
      });

      it("$or", async () => {
        expect(keys(await find({ $or: [{ status: "gone" }, { "profile.age": { $lt: 18 } }] }))).toEqual(
          ["u2", "u3"],
        );
      });

      it("$in / $nin", async () => {
        expect(keys(await find({ name: { $in: ["Ann", "Cid"] } }))).toEqual(["u1", "u3"]);
        expect(keys(await find({ name: { $nin: ["Ann"] } }))).toEqual(["u2", "u3"]);
      });

      it("$ne matches different values AND missing fields (Mongo semantics)", async () => {
        // u3 has no `vip` field; $ne should include it.
        expect(keys(await find({ vip: { $ne: true } }))).toEqual(["u2", "u3"]);
      });

      it("$exists distinguishes present from missing", async () => {
        expect(keys(await find({ vip: { $exists: true } }))).toEqual(["u1", "u2"]);
        expect(keys(await find({ vip: { $exists: false } }))).toEqual(["u3"]);
      });

      it("boolean equality", async () => {
        expect(keys(await find({ vip: true }))).toEqual(["u1"]);
        expect(keys(await find({ vip: false }))).toEqual(["u2"]);
      });

      it("sort + limit + offset", async () => {
        const desc = await find({}, { sort: [{ path: "profile.age", direction: "desc" }] });
        expect(desc.map((r) => r.key)).toEqual(["u3", "u1", "u2"]);
        const page = await find(
          {},
          { sort: [{ path: "profile.age", direction: "asc" }], limit: 1, offset: 1 },
        );
        expect(page.map((r) => r.key)).toEqual(["u1"]);
      });

      it("empty where matches all", async () => {
        expect(keys(await find({}))).toEqual(["u1", "u2", "u3"]);
      });

      it("keyPrefix scopes the scan (namespace isolation)", async () => {
        // Two logical namespaces sharing one physical store. find() with a
        // keyPrefix must never leak across the boundary — the regression that
        // the real-DB e2e suite caught.
        await put("ns1:a", { tag: "x" });
        await put("ns1:b", { tag: "x" });
        await put("ns2:a", { tag: "x" });
        const scoped = await driver.find(parseWhere({ tag: "x" }), parseFindOptions({}), "ns1:");
        expect(keys(scoped)).toEqual(["ns1:a", "ns1:b"]);
        // An empty where under a prefix is still confined to that prefix.
        const all1 = await driver.find(parseWhere({}), parseFindOptions({}), "ns1:");
        expect(keys(all1)).toEqual(["ns1:a", "ns1:b"]);
      });
    });

    describe("ensureIndex", () => {
      it("is callable and does not change results", async () => {
        await put("u1", { profile: { age: 30 } });
        await driver.ensureIndex("profile.age");
        expect(keys(await find({ "profile.age": { $gte: 30 } }))).toEqual(["u1"]);
      });
    });

    describe("raw escape hatch", () => {
      it("exposes a native handle", () => {
        expect(driver.raw()).toBeDefined();
      });
    });

    describe("Milestone 5/6 extended query operators, projection & sorted cursor", () => {
      it("evaluates $startsWith, $contains, $like, $size, and $all consistently", async () => {
        await driver.set("m1", JSON.stringify({ name: "alpha_prod", tags: ["node", "ts", "sql"], code: "A-100" }));
        await driver.set("m2", JSON.stringify({ name: "beta_dev", tags: ["node", "go"], code: "B-200" }));
        await driver.set("m3", JSON.stringify({ name: "gamma_stage", tags: ["py"], code: "A_300" }));

        const starts = await driver.find(parseWhere({ name: { $startsWith: "alpha_" } }));
        expect(starts.map((e) => e.key)).toEqual(["m1"]);

        const contains = await driver.find(parseWhere({ name: { $contains: "_dev" } }));
        expect(contains.map((e) => e.key)).toEqual(["m2"]);

        const size2 = await driver.find(parseWhere({ tags: { $size: 2 } }));
        expect(size2.map((e) => e.key)).toEqual(["m2"]);

        const allNodeTs = await driver.find(parseWhere({ tags: { $all: ["ts", "node"] } }));
        expect(allNodeTs.map((e) => e.key)).toEqual(["m1"]);

        const likeA = await driver.find(parseWhere({ code: { $like: "A-%" } }));
        expect(likeA.map((e) => e.key)).toEqual(["m1"]);
      });

      it("supports select pushdown and sorted keyset findCursor cleanly", async () => {
        await driver.set("s1", JSON.stringify({ score: 2, keep: "a", drop: "big".repeat(20) }));
        await driver.set("s2", JSON.stringify({ score: 30, keep: "b", drop: "big".repeat(20) }));
        await driver.set("s3", JSON.stringify({ score: 10, keep: "c", drop: "big".repeat(20) }));
        await driver.set("s4", JSON.stringify({ keep: "d" })); // score null/absent

        const projected = await driver.find(
          parseWhere({ keep: { $exists: true } }),
          parseFindOptions({
            select: ["keep"],
            sort: [{ path: "keep", direction: "asc" }],
          }),
        );
        expect(projected.map((e) => JSON.parse(e.value))).toEqual([
          { keep: "a" },
          { keep: "b" },
          { keep: "c" },
          { keep: "d" },
        ]);

        const ascSorted = await driver.find(
          parseWhere({ score: { $exists: true } }),
          parseFindOptions({
            sort: [{ path: "score", direction: "asc" }],
          }),
        );
        expect(ascSorted.map((e) => e.key)).toEqual(["s1", "s3", "s2"]);

        if (driver.findCursor) {
          const streamed: string[] = [];
          for await (const e of driver.findCursor(
            parseWhere({}),
            parseFindOptions({
              sort: [{ path: "score", direction: "desc" }],
            }),
          )) {
            streamed.push(e.key);
          }
          expect(streamed).toHaveLength(4);
          expect(new Set(streamed)).toEqual(new Set(["s1", "s2", "s3", "s4"]));
          // Non-null numeric descending order must be 30 -> 10 -> 2 (not lexical "30" -> "2" -> "10")
          const nonNullKeys = streamed.filter((k) => k !== "s4");
          expect(nonNullKeys).toEqual(["s2", "s3", "s1"]);
        }

        if (driver.update) {
          const winners: string[] = [];
          await Promise.all(
            ["w1", "w2", "w3", "w4"].map(async (tag) => {
              try {
                await driver.update!("race_create_key", (curr) => {
                  if (curr !== undefined) {
                    throw new Error("__RACE_ALREADY_EXISTS__");
                  }
                  return { value: JSON.stringify({ winner: tag }) };
                });
                winners.push(tag);
              } catch (err: any) {
                if (err?.message !== "__RACE_ALREADY_EXISTS__") throw err;
              }
            }),
          );
          expect(winners).toHaveLength(1);
          const stored = await driver.get("race_create_key");
          expect(stored && JSON.parse(stored.value).winner).toBe(winners[0]);
        }
      });

      it("handles cross-type comparisons, $like escaping, immediate expiry TTLs, and non-object select projections", async () => {
        // Cross-type comparisons
        await driver.set("t_num", JSON.stringify({ v: 1, flag: 1, label: "a\\b|c" }));
        await driver.set("t_str", JSON.stringify({ v: "1", flag: false, label: "axb|c" }));
        await driver.set("t_bool", JSON.stringify({ v: true, flag: true, label: "a_b_c" }));

        expect(keys(await find({ v: "1" }))).toEqual(["t_str"]);
        expect(keys(await find({ flag: true }))).toEqual(["t_bool"]);
        expect(keys(await find({ v: { $gt: 0 } }))).toEqual(["t_num"]);
        expect(keys(await find({ v: { $lt: 100 } }))).toEqual(["t_num"]);

        // $like treats backslash and pipe as literal characters consistently
        expect(keys(await find({ label: { $like: "a\\b|c" } }))).toEqual(["t_num"]);

        // Non-object values survive select projection cleanly
        await driver.set("p_num", JSON.stringify(42));
        await driver.set("p_arr", JSON.stringify([1, 2]));
        await driver.set("p_null", JSON.stringify(null));
        const nonObjRows = await driver.find(
          parseWhere({}),
          parseFindOptions({ select: ["v"] }),
        );
        const byKey = new Map(nonObjRows.map((r) => [r.key, JSON.parse(r.value)]));
        expect(byKey.get("p_num")).toBe(42);
        expect(byKey.get("p_arr")).toEqual([1, 2]);
        expect(byKey.get("p_null")).toBeNull();

        // Immediate expiry TTL (0, -1, NaN) deletes or omits the entry
        await driver.set("ttl_zero", JSON.stringify("x"), 0);
        await driver.set("ttl_neg", JSON.stringify("x"), -10);
        await driver.set("ttl_nan", JSON.stringify("x"), Number.NaN);
        expect(await driver.get("ttl_zero")).toBeUndefined();
        expect(await driver.get("ttl_neg")).toBeUndefined();
        expect(await driver.get("ttl_nan")).toBeUndefined();
      });
    });
  });
}
