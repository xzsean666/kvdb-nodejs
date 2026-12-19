import { afterEach, describe, expect, it, vi } from "vitest";
import { AutoIndexManager } from "../../src/core/auto-index.js";
import { KVDB } from "../../src/core/kvdb.js";
import { collectFieldPaths } from "../../src/query/paths.js";
import { parseWhere } from "../../src/query/parser.js";
import { PubSubManager } from "../../src/pubsub/pubsub.js";

describe("TASK-046: PubSub, BlobStorage & AutoIndex Hardening", () => {
  const dbs: KVDB[] = [];

  afterEach(async () => {
    while (dbs.length > 0) {
      await dbs.pop()!.close().catch(() => {});
    }
  });

  it("PubSubManager delivers same-millisecond cross-instance events without drops or unhandled rejections", async () => {
    const db1 = new KVDB({ driver: "sqlite", url: ":memory:" });
    dbs.push(db1);
    const sharedDriver = await (db1 as any).getDriver();

    // Two PubSub managers sharing one event table to simulate multi-instance polling
    const psA = new PubSubManager(db1, { pollIntervalMs: 15, tableName: "_ps_shared" });
    const psB = new PubSubManager(db1, { pollIntervalMs: 15, tableName: "_ps_shared" });
    expect(sharedDriver).toBeDefined();

    const receivedB: string[] = [];
    const subB = await psB.subscribe<string>("events", async (payload) => {
      receivedB.push(payload);
      if (payload === "boom") {
        throw new Error("subscriber failure should be contained");
      }
    });

    // Publish two events rapidly (likely same millisecond) with forced identical timestamp
    const now = Date.now() + 5;
    const t = db1.table<any>("_ps_shared", { autoBatch: false, cache: false, internal: true });
    await t.set("e1", { channel: "events", payload: "boom", timestamp: now, id: "e1", _sender: "other" }, { ttlMs: 60_000 });
    await t.set("e2", { channel: "events", payload: "ok", timestamp: now, id: "e2", _sender: "other" }, { ttlMs: 60_000 });

    await new Promise((r) => setTimeout(r, 80));
    expect(receivedB).toEqual(["boom", "ok"]);

    await subB.unsubscribe();
    await psA.close();
    await psB.close();
  });

  it("BlobStorage uses versioned chunks, cleans up replaced versions, validates options, and forbids softDelete", async () => {
    const db = new KVDB({ driver: "sqlite", url: ":memory:" });
    dbs.push(db);

    const soft = db.table("soft_blobs", { softDelete: true });
    await expect(soft.putBlob("x", Buffer.from("hi"))).rejects.toThrow(/softDelete/i);

    const files = db.table("files");
    await expect(files.putBlob("bad", Buffer.from("hi"), { chunkSize: 0 })).rejects.toThrow(/chunkSize/);
    await expect(files.putBlob("bad", Buffer.from("hi"), { chunkSize: 1.5 })).rejects.toThrow(/chunkSize/);

    const m1 = await files.putBlob("doc.bin", Buffer.alloc(100, 1), { chunkSize: 25 });
    expect(m1.totalChunks).toBe(4);
    expect(m1.version).toBeTypeOf("string");

    // Overwrite with smaller payload (1 chunk) and verify old version's 4 chunks were removed
    const m2 = await files.putBlob("doc.bin", Buffer.alloc(10, 2), { chunkSize: 25 });
    expect(m2.totalChunks).toBe(1);
    expect(m2.version).not.toBe(m1.version);

    const raw = (await db.raw()) as import("node:sqlite").DatabaseSync;
    const rows = raw
      .prepare(`SELECT key FROM kvdb_kv WHERE key LIKE 'files:_blob:doc.bin:v:%'`)
      .all() as { key: string }[];
    expect(rows).toHaveLength(1);
    expect(rows[0]!.key).toContain(`:v:${m2.version}:chunk:0`);

    const data = await files.getBlob("doc.bin");
    expect(data?.equals(Buffer.alloc(10, 2))).toBe(true);

    // Partial upload failure cleans up chunks written during failed attempt
    let setCalls = 0;
    const origSet = files.set.bind(files);
    vi.spyOn(files, "set").mockImplementation(async (k, v, opts) => {
      setCalls++;
      if (setCalls === 2) throw new Error("disk full");
      return origSet(k, v, opts);
    });
    await expect(files.putBlob("fail.bin", Buffer.alloc(60, 3), { chunkSize: 20 })).rejects.toThrow("disk full");
    const leaked = raw
      .prepare(`SELECT key FROM kvdb_kv WHERE key LIKE 'files:_blob:fail.bin:%'`)
      .all();
    expect(leaked).toHaveLength(0);
  });

  it("collectFieldPaths deduplicates repeated paths and AutoIndexManager release() allows transient failure retry", () => {
    const ast = parseWhere({
      $and: [{ "profile.age": { $gte: 18 } }, { "profile.age": { $lte: 65 } }],
    });
    expect(collectFieldPaths(ast)).toEqual(["profile.age"]);

    const mgr = new AutoIndexManager(2);
    expect(mgr.record(collectFieldPaths(ast))).toEqual([]);
    expect(mgr.record(collectFieldPaths(ast))).toEqual(["profile.age"]);
    expect(mgr.record(collectFieldPaths(ast))).toEqual([]); // already indexed
    mgr.release("profile.age");
    expect(mgr.record(collectFieldPaths(ast))).toEqual(["profile.age"]); // retriable after failure
  });
});
