// Multi-driver comparative benchmark suite (SQLite + optional PostgreSQL, MySQL, MongoDB, Redis).
// Configure live engines via KVDB_TEST_PG_URL, KVDB_TEST_MYSQL_URL, KVDB_TEST_MONGO_URL, KVDB_TEST_REDIS_URL.

import { performance } from "node:perf_hooks";
import { KVDB } from "../src/core/kvdb.js";
import type { KVDBDriverName } from "../src/core/kvdb.js";

interface DriverTarget {
  label: string;
  driver: KVDBDriverName;
  url?: string;
  pointCount: number;
  batchCount: number;
}

function fmtRate(count: number, ms: number): string {
  const ops = Math.round(count / (ms / 1000));
  return `${ops.toLocaleString()} ops/s (${ms.toFixed(1)}ms)`;
}

async function benchTarget(target: DriverTarget): Promise<void> {
  const db = new KVDB({
    driver: target.driver,
    url: target.url,
    tablePrefix: `bench_${Date.now().toString(36)}_`,
    autoBatch: { maxBatchSize: 50, maxWaitMs: 10 },
  });

  try {
    await db.connect();
  } catch (err: any) {
    console.log(`  ⏭  ${target.label}: skipped (${err?.message ?? err})`);
    await db.close().catch(() => {});
    return;
  }

  try {
    const directTable = db.table("direct", { autoBatch: false });
    await directTable.clear();

    // 1. Direct sequential writes
    const t0 = performance.now();
    for (let i = 0; i < target.pointCount; i++) {
      await directTable.set(`k:${i}`, {
        idx: i,
        name: `user-${i}`,
        tags: i % 2 === 0 ? ["pro", "active"] : ["free"],
        payload: "x".repeat(256),
      });
    }
    const writeMs = performance.now() - t0;

    // 2. Direct sequential reads
    const t1 = performance.now();
    for (let i = 0; i < target.pointCount; i++) {
      await directTable.get(`k:${i}`);
    }
    const readMs = performance.now() - t1;

    // 3. Query with select pushdown
    const t2 = performance.now();
    const matched = await directTable.find({
      where: { tags: { $all: ["pro"] } },
      select: ["idx", "name"],
      sort: [{ path: "idx", direction: "asc" }],
    });
    const queryMs = performance.now() - t2;

    // 4. Micro-batch pipelined writes
    const batchTable = db.table("batched", { autoBatch: { maxBatchSize: 100, maxWaitMs: 10 } });
    await batchTable.clear();
    const t3 = performance.now();
    await Promise.all(
      Array.from({ length: target.batchCount }, (_, i) =>
        batchTable.set(`b:${i}`, { idx: i, tag: "batch" }),
      ),
    );
    const batchMs = performance.now() - t3;

    // 5. Redis 1-RTT Lock / RateLimiter check when available
    let extInfo = "";
    const lock = await db.acquireLock("bench-lock", { ttlMs: 3000, waitTimeoutMs: 500 });
    await lock?.release();
    const rl = db.rateLimiter({ limit: 1000, windowMs: 60_000 });
    const t4 = performance.now();
    await rl.consume("bench-client");
    extInfo = ` | RateLimit 1-op: ${(performance.now() - t4).toFixed(2)}ms`;

    await directTable.clear();
    await batchTable.clear();

    console.log(`\n▶ ${target.label}`);
    console.log(`  ├─ Direct Set (${target.pointCount})   : ${fmtRate(target.pointCount, writeMs)}`);
    console.log(`  ├─ Direct Get (${target.pointCount})   : ${fmtRate(target.pointCount, readMs)}`);
    console.log(`  ├─ Batched Set (${target.batchCount}) : ${fmtRate(target.batchCount, batchMs)}`);
    console.log(`  └─ $all + select Find    : ${matched.length} rows in ${queryMs.toFixed(2)}ms${extInfo}`);
  } finally {
    await db.close();
  }
}

async function main() {
  console.log("================================================================================");
  console.log("               KVDB SDK — Multi-Driver Comparative Benchmark Suite              ");
  console.log("================================================================================");

  const targets: DriverTarget[] = [
    { label: "SQLite (:memory:, node:sqlite)", driver: "sqlite", url: ":memory:", pointCount: 500, batchCount: 1000 },
  ];
  if (process.env.KVDB_TEST_PG_URL) {
    targets.push({ label: "PostgreSQL (live)", driver: "postgresql", url: process.env.KVDB_TEST_PG_URL, pointCount: 100, batchCount: 500 });
  }
  if (process.env.KVDB_TEST_MYSQL_URL) {
    targets.push({ label: "MySQL (live)", driver: "mysql", url: process.env.KVDB_TEST_MYSQL_URL, pointCount: 100, batchCount: 500 });
  }
  if (process.env.KVDB_TEST_MONGO_URL) {
    targets.push({ label: "MongoDB (live)", driver: "mongodb", url: process.env.KVDB_TEST_MONGO_URL, pointCount: 100, batchCount: 500 });
  }
  if (process.env.KVDB_TEST_REDIS_URL) {
    targets.push({ label: "Redis (live)", driver: "redis", url: process.env.KVDB_TEST_REDIS_URL, pointCount: 200, batchCount: 500 });
  }

  for (const t of targets) {
    await benchTarget(t);
  }
  console.log("\n================================================================================");
}

main().catch((err) => {
  console.error("Benchmark failed:", err);
  process.exit(1);
});
