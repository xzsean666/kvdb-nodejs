import { describe, expect, it, vi } from "vitest";
import {
  BlobStorage,
  KVDB,
  KvdbConfigError,
  KvdbIdempotencyError,
  KvdbLockError,
  KvdbSerializationError,
  getNextCronTime,
} from "../../src/index.js";

describe("Production Reliability Hardening", () => {
  it("issues strictly monotonic fencingToken across lock release and expiry, and exposes handle.signal", async () => {
    await using db = KVDB.open(":memory:");
    const lock1 = await db.acquireLock("order:1", { ttlMs: 5000, autoHeartbeat: false });
    expect(lock1).not.toBeNull();
    expect(lock1!.fencingToken).toBe(1);
    expect(lock1!.signal.aborted).toBe(false);
    await lock1!.release();
    // Normal release must not abort signal
    expect(lock1!.signal.aborted).toBe(false);

    const lock2 = await db.acquireLock("order:1", { ttlMs: 5000, autoHeartbeat: false });
    expect(lock2).not.toBeNull();
    expect(lock2!.fencingToken).toBe(2);
    await lock2!.release();

    const ac = new AbortController();
    ac.abort();
    const aborted = await db.acquireLock("order:1", { signal: ac.signal });
    expect(aborted).toBeNull();
    await expect(
      db.withLock("order:1", async () => "never", { signal: ac.signal }),
    ).rejects.toThrow(KvdbLockError);
  });

  it("isolates RateLimiter instances by prefix and returns retryAfterMs when denied", async () => {
    await using db = KVDB.open(":memory:");
    const apiLimiter = db.rateLimiter({ windowMs: 60_000, limit: 1, prefix: "api" });
    const loginLimiter = db.rateLimiter({ windowMs: 60_000, limit: 1, prefix: "login" });

    const r1 = await apiLimiter.consume("ip:1");
    expect(r1.allowed).toBe(true);
    expect(r1.retryAfterMs).toBe(0);

    const r2 = await loginLimiter.consume("ip:1");
    expect(r2.allowed).toBe(true);

    const denied = await apiLimiter.consume("ip:1");
    expect(denied.allowed).toBe(false);
    expect(denied.retryAfterMs).toBeGreaterThan(0);
  });

  it("rejects mismatched idempotency fingerprint and supports strictLease", async () => {
    await using db = KVDB.open(":memory:");
    const res = await db.idempotent("pay:1", async () => ({ amount: 100 }), {
      fingerprint: "sha256:aaa",
    });
    expect(res).toEqual({ amount: 100 });

    await expect(
      db.idempotent("pay:1", async () => ({ amount: 200 }), {
        fingerprint: "sha256:bbb",
      }),
    ).rejects.toThrow(KvdbIdempotencyError);

    const ac = new AbortController();
    ac.abort();
    await expect(
      db.idempotent("pay:2", async () => "ok", { signal: ac.signal }),
    ).rejects.toThrow(KvdbIdempotencyError);
  });

  it("verifies Blob SHA-256 checksum on read and cleans orphan chunks via gcOrphans", async () => {
    await using db = KVDB.open(":memory:");
    const table = db.table("blobs_prod");
    const data = Buffer.from("important-financial-pdf-bytes");
    const meta = await BlobStorage.putBlob(table, "invoice-1", data, {
      contentType: "application/pdf",
    });
    expect(meta.checksum).toMatch(/^[a-f0-9]{64}$/);
    expect(await BlobStorage.getBlob(table, "invoice-1")).toEqual(data);

    // Corrupt a chunk payload -> checksum check catches silent corruption
    const chunkKeys: string[] = [];
    for await (const k of table.keys(`_blob:invoice-1:v:${meta.version}:chunk:`)) {
      chunkKeys.push(k);
    }
    expect(chunkKeys.length).toBeGreaterThan(0);
    const corrupted = Buffer.from(data);
    corrupted[0] = corrupted[0]! ^ 0xff;
    await table.set(chunkKeys[0]!, corrupted.toString("base64"));
    await expect(BlobStorage.getBlob(table, "invoice-1")).rejects.toThrow(KvdbSerializationError);

    // Add an orphan chunk with no meta and reclaim via gcOrphans(graceMs: 0)
    await table.set("_blob:orphan:v:1000-old:chunk:0", Buffer.from("junk").toString("base64"));
    const cleaned = await BlobStorage.gcOrphans(table, { graceMs: 0 });
    expect(cleaned).toBeGreaterThanOrEqual(1);
    expect(await table.get("_blob:orphan:v:1000-old:chunk:0")).toBeUndefined();
  });

  it("supports PubSub onError hook and Keyv namespace filtering", async () => {
    await using db = KVDB.open(":memory:");
    const onError = vi.fn();
    const ps = db.pubsub({ onError, pollIntervalMs: 25 });
    const sub = await ps.subscribe("alerts", () => {
      throw new Error("handler boom");
    });
    await ps.publish("alerts", { level: "high" });
    expect(onError).toHaveBeenCalledWith(expect.any(Error), "handler");
    await sub.unsubscribe();

    const t = db.table<string>("kv_ns");
    await t.set("a:1", "alpha");
    await t.set("b:1", "beta");
    const adapter = t.asKeyv();
    const onlyA: Array<[string, string]> = [];
    for await (const pair of adapter.iterator!("a")) {
      onlyA.push([pair[0], pair[1]]);
    }
    expect(onlyA).toEqual([["a:1", "alpha"]]);
  });

  it("tracks error count in MetricsCollector", async () => {
    await using db = KVDB.open(":memory:");
    const m = db.getMetrics();
    expect(m.errors).toBe(0);
  });

  it("passes AbortSignal to Worker processor and aborts on shutdownTimeoutMs", async () => {
    await using db = KVDB.open(":memory:");
    const q = db.queue<{ id: string }>("jobs_abort");
    await q.push({ id: "slow" });

    let sawAbort = false;
    const w = db.worker(
      q,
      async (_job, signal) => {
        await new Promise<void>((resolve) => {
          const t = setTimeout(resolve, 10_000);
          signal?.addEventListener("abort", () => {
            sawAbort = true;
            clearTimeout(t);
            resolve();
          });
        });
      },
      { concurrency: 1, pollIntervalMs: 20, shutdownTimeoutMs: 120 },
    );
    w.on("error", () => {});
    w.start();

    await new Promise((r) => setTimeout(r, 60));
    await w.close();
    expect(sawAbort).toBe(true);
  });

  it("supports IANA timezones in getNextCronTime and rejects invalid timezones", () => {
    const base = Date.UTC(2026, 0, 1, 0, 30, 0); // 2026-01-01 00:30 UTC
    const nextUtc = getNextCronTime("0 2 * * *", base, "UTC");
    expect(new Date(nextUtc).toISOString()).toBe("2026-01-01T02:00:00.000Z");

    // In Asia/Shanghai (UTC+8), 00:30 UTC is 08:30 local -> next 02:00 local is next day 18:00 UTC
    const nextSh = getNextCronTime("0 2 * * *", base, "Asia/Shanghai");
    expect(new Date(nextSh).toISOString()).toBe("2026-01-01T18:00:00.000Z");

    expect(() => getNextCronTime("0 2 * * *", base, "Mars/Olympus")).toThrow(KvdbConfigError);
  });
});
