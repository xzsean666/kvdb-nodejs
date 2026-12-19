import { describe, it, expect } from "vitest";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import * as rootExports from "../../src/index.js";
import * as cacheExports from "../../src/cache/index.js";
import * as queueExports from "../../src/queue/index.js";
import * as decoratorExports from "../../src/decorators/index.js";
import {
  KVDB,
  detectDriverFromUrl,
  defineSchema,
  Cache,
  MemoryStore,
  KvdbConfigError,
  isKvdbError,
} from "../../src/index.js";

const SUBPATH_EXPORTS: Record<string, Record<string, unknown>> = {
  "kvdb-sdk": rootExports,
  "kvdb-sdk/cache": cacheExports,
  "kvdb-sdk/queue": queueExports,
  "kvdb-sdk/decorators": decoratorExports,
};

describe("AI Skill DocTest & Strict URL Detection", () => {
  it("detectDriverFromUrl accepts supported schemes & local paths, and rejects unknown scheme:// URLs", () => {
    expect(detectDriverFromUrl(":memory:")).toBe("sqlite");
    expect(detectDriverFromUrl("./data/app.db")).toBe("sqlite");
    expect(detectDriverFromUrl("sqlite::memory:")).toBe("sqlite");
    expect(detectDriverFromUrl("sqlite:///tmp/test.db")).toBe("sqlite");
    expect(detectDriverFromUrl("postgres://user:pass@localhost/db")).toBe("postgresql");
    expect(detectDriverFromUrl("postgresql://localhost/db")).toBe("postgresql");
    expect(detectDriverFromUrl("mysql://localhost/db")).toBe("mysql");
    expect(detectDriverFromUrl("mariadb://localhost/db")).toBe("mysql");
    expect(detectDriverFromUrl("mongodb://localhost/db")).toBe("mongodb");
    expect(detectDriverFromUrl("mongodb+srv://cluster/db")).toBe("mongodb");
    expect(detectDriverFromUrl("redis://localhost:6379")).toBe("redis");
    expect(detectDriverFromUrl("rediss://localhost:6379")).toBe("redis");

    expect(() => detectDriverFromUrl("postgre://user:pass@localhost/db")).toThrow(KvdbConfigError);
    expect(() => detectDriverFromUrl("mongo://localhost/db")).toThrow(KvdbConfigError);
    expect(() => detectDriverFromUrl("cockroachdb://localhost/db")).toThrow(KvdbConfigError);
    expect(() => KVDB.open("typo://localhost/db")).toThrow(KvdbConfigError);
  });

  it("keeps docs/AI/SKILL.md imports in sync with real SDK exports and free of known stale APIs", () => {
    const skillPath = resolve(process.cwd(), "docs/AI/SKILL.md");
    const content = readFileSync(skillPath, "utf8");

    // Extract code blocks (skip prose / checklist sections)
    const codeBlocks = Array.from(content.matchAll(/```(?:ts|typescript)\n([\s\S]*?)```/g)).map(
      (m) => m[1]!,
    );
    expect(codeBlocks.length).toBeGreaterThanOrEqual(4);

    const combinedCode = codeBlocks.join("\n");
    const codeWithoutComments = combinedCode.replace(/(^|\s)\/\/[^\n]*/gm, "$1");

    // Guard against previously-drifted hallucinated APIs returning in code examples
    expect(codeWithoutComments).not.toMatch(/\.add\s*\(/);
    expect(codeWithoutComments).not.toMatch(/\bjob\.data\b/);
    expect(codeWithoutComments).not.toMatch(/new\s+MemoryStore\s*\(\s*\{[^}]*ttlMs/);
    expect(codeWithoutComments).not.toMatch(/new\s+RedisStore\s*\(\s*\{[^}]*(?<![/"'])\bredis\s*:/);
    expect(codeWithoutComments).not.toMatch(/\.wrap\s*\([^,]+,[^,]+,\s*\d+\s*\)/);

    // Verify every value import in SKILL.md actually exists in the exported module
    for (const match of combinedCode.matchAll(/import\s+\{([^}]+)\}\s+from\s+"(kvdb-sdk(?:\/[^"]+)?)"/g)) {
      const names = match[1]!
        .split(",")
        .map((s) => s.trim())
        .filter((s) => s.length > 0 && !s.startsWith("type "));
      const pkg = match[2]!;
      const mod = SUBPATH_EXPORTS[pkg];
      if (!mod) continue;
      for (const rawName of names) {
        const imported = rawName.split(/\s+as\s+/)[0]!.trim();
        expect(mod, `Export "${imported}" missing from "${pkg}"`).toHaveProperty(imported);
      }
    }
  });

  it("runs the core SKILL.md integration path end-to-end", async () => {
    await using db = KVDB.open(":memory:", {
      tablePrefix: "doc_",
      poolConfig: { maxConnections: 4, connectTimeoutMs: 2000 },
    });

    const tokenSchema = defineSchema({
      primaryKey: { name: "address", type: "string" },
      keys: {
        symbol: { type: "string", index: true },
        chain: { type: "string", path: "meta.chain", index: true },
        isL2: { type: "boolean", path: "meta.isL2", default: false, index: true },
        holders: { type: "integer", default: 0 },
      },
      indexes: [{ name: "idx_chain_symbol", keys: ["chain", "symbol"], unique: true }],
    });

    const tokens = db.schemaTable<{
      address: string;
      symbol: string;
      meta: { chain: string; isL2: boolean };
      holders: number;
    }>("tokens", tokenSchema);

    const ins = await tokens.insert({
      address: "0x1",
      symbol: "ETH",
      meta: { chain: "ethereum", isL2: false },
      holders: 5000,
    });
    expect(ins.columns.chain).toBe("ethereum");

    const found = await tokens.getBy("symbol", "ETH");
    expect(found?.key).toBe("0x1");
    expect(found?.keys?.chain).toBe("ethereum");

    // Verify `where: { keys: ..., value: ... }` and `find({ keys: ... })` route to physical columns
    const viaWhereKeys = await tokens.find({
      where: { keys: { chain: "ethereum" }, value: { "meta.isL2": false } },
    });
    expect(viaWhereKeys).toHaveLength(1);
    expect(viaWhereKeys[0]!.key).toBe("0x1");

    const viaTopKeys = await tokens.find({ keys: { symbol: "ETH" } });
    expect(viaTopKeys).toHaveLength(1);

    const plan = await tokens.explain({ where: { keys: { chain: "ethereum" } } });
    expect(plan.usedPhysicalColumns).toContain("chain");

    const updatedRec = await tokens.updateRecord("0x1", (curr) => ({
      value: { ...curr!.value, holders: 5500 },
      keys: { holders: 5500 },
    }));
    expect(updatedRec.keys.holders).toBe(5500);
    expect(updatedRec.columns.holders).toBe(5500);

    await db.transaction(async () => {
      await tokens.patch("0x1", { holders: 6000 });
    });
    expect((await tokens.get("0x1"))?.holders).toBe(6000);

    try {
      await tokens.getOrThrow("missing");
      expect.unreachable("should throw");
    } catch (err) {
      expect(isKvdbError(err, "NOT_FOUND")).toBe(true);
    }

    const cache = new Cache({ stores: [new MemoryStore({ max: 100 })] });
    const wrapped = await cache.wrap("k", async () => "ok", { ttlMs: 1000 });
    expect(wrapped).toBe("ok");
    await cache.close();

    const q = db.queue<{ orderId: string }>("orders");
    await q.push({ orderId: "o1" }, { priority: -5 });
    await q.push({ orderId: "o2" }, { priority: 10 });
    expect((await q.getStats()).waiting).toBe(2);
    const popped = await q.pop();
    expect(popped?.payload.orderId).toBe("o1");
    await q.ack(popped!.id, popped!.lockToken!);

    const lockRes = await db.withLock("l1", async () => "locked", { ttlMs: 5000 });
    expect(lockRes).toBe("locked");

    const limiter = db.rateLimiter({ windowMs: 60_000, limit: 2 });
    expect((await limiter.consume("ip1", 1)).allowed).toBe(true);

    expect(await db.idempotent("idem1", async () => 42, { ttlMs: 5000 })).toBe(42);
    expect(typeof tokens.asKeyv().get).toBe("function");
  });
});
