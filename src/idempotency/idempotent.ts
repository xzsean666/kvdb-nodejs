// Idempotency execution guard (docs/SPEC.md §21)
import { randomUUID } from "node:crypto";
import type { KVDB } from "../core/kvdb.js";
import type { Table } from "../core/table.js";
import { KvdbIdempotencyError, isWriteContentionError } from "../core/errors.js";
import type { IdempotentOptions, IdempotencyRecord } from "./types.js";

const DEFAULT_IDEMPOTENCY_TABLE = "_kvdb_idempotency";
const DEFAULT_TTL_MS = 86_400_000; // 24 hours
const DEFAULT_TIMEOUT_MS = 10_000;
const DEFAULT_RETRY_INTERVAL_MS = 100;
const MAX_CUSTOM_TABLES = 100;
const MAX_STORED_ERROR_LEN = 512;

const IDEMPOTENT_BUSY = Symbol("kvdb.idempotent.busy");
const CLAIM_LOST = Symbol("kvdb.idempotent.claimLost");

function getErrorMessage(err: unknown): unknown {
  if (err && typeof err === "object" && "message" in err) {
    return (err as { message?: unknown }).message;
  }
  return undefined;
}

function assertFingerprintMatches(
  record: IdempotencyRecord | undefined,
  fingerprint: string | undefined,
): void {
  if (
    record &&
    record.status !== "rejected" &&
    record.fingerprint !== fingerprint
  ) {
    throw new KvdbIdempotencyError(
      "Idempotency key reused with different request fingerprint",
    );
  }
}

function sleepWithAbort(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0 || signal?.aborted) {
    return Promise.resolve();
  }
  return new Promise<void>((resolve) => {
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    timer.unref?.();
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

export class IdempotencyManager {
  private readonly db: KVDB;
  private readonly defaultTableName: string;
  private readonly table: Table<IdempotencyRecord>;
  private readonly customTables = new Map<string, Table<IdempotencyRecord>>();

  constructor(db: KVDB, tableName: string = DEFAULT_IDEMPOTENCY_TABLE) {
    this.db = db;
    this.defaultTableName = tableName;
    this.table = db.table<IdempotencyRecord>(tableName, {
      autoBatch: false,
      cache: false,
      internal: true,
    });
  }

  private getTable(tableName?: string): Table<IdempotencyRecord> {
    if (!tableName || tableName === this.defaultTableName) {
      return this.table;
    }
    let custom = this.customTables.get(tableName);
    if (custom) {
      // Refresh LRU insertion order
      this.customTables.delete(tableName);
      this.customTables.set(tableName, custom);
      return custom;
    }
    if (this.customTables.size >= MAX_CUSTOM_TABLES) {
      const oldestKey = this.customTables.keys().next().value;
      if (oldestKey !== undefined) {
        this.customTables.delete(oldestKey);
      }
    }
    custom = this.db.table<IdempotencyRecord>(tableName, {
      autoBatch: false,
      cache: false,
      internal: true,
    });
    this.customTables.set(tableName, custom);
    return custom;
  }

  /**
   * Execute an operation idempotently.
   * Concurrent invocations with the same key wait for the in-flight execution,
   * while future invocations within `ttlMs` return the cached result.
   */
  async idempotent<T>(
    key: string,
    fn: () => Promise<T>,
    options: IdempotentOptions = {},
  ): Promise<T> {
    const ttlMs = options.ttlMs ?? DEFAULT_TTL_MS;
    const timeoutMs = options.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    const retryIntervalMs = options.retryIntervalMs ?? DEFAULT_RETRY_INTERVAL_MS;
    const fingerprint = options.fingerprint;
    const strictLease = options.strictLease ?? true;
    const signal = options.signal;

    if (!Number.isFinite(ttlMs) || ttlMs <= 0) {
      throw new KvdbIdempotencyError("Idempotency ttlMs must be a positive finite number");
    }
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      throw new KvdbIdempotencyError("Idempotency timeoutMs must be a positive finite number");
    }
    if (!Number.isFinite(retryIntervalMs) || retryIntervalMs <= 0) {
      throw new KvdbIdempotencyError("Idempotency retryIntervalMs must be a positive finite number");
    }
    if (fingerprint !== undefined && typeof fingerprint !== "string") {
      throw new KvdbIdempotencyError("Idempotency fingerprint must be a string");
    }
    if (signal?.aborted) {
      throw new KvdbIdempotencyError(
        `Idempotent execution for key "${key}" aborted`,
        { cause: signal.reason },
      );
    }

    const targetTable = this.getTable(options.tableName);
    const pendingTtlMs = Math.max(ttlMs, timeoutMs + 5000);
    const startTime = Date.now();

    while (true) {
      if (signal?.aborted) {
        throw new KvdbIdempotencyError(
          `Idempotent execution for key "${key}" aborted`,
          { cause: signal.reason },
        );
      }

      // 1. Fast read path: if already resolved, verify fingerprint and return immediately
      const cached = await targetTable.get(key);
      assertFingerprintMatches(cached, fingerprint);
      if (cached?.status === "resolved") {
        return cached.result as T;
      }

      // 2. Try to claim execution atomically with a unique claimToken
      const claimToken = randomUUID();
      let claimed = false;
      let existingRecord: IdempotencyRecord | undefined;

      try {
        await targetTable.update(
          key,
          (curr) => {
            assertFingerprintMatches(curr, fingerprint);
            const now = Date.now();
            const pendingRecord: IdempotencyRecord =
              fingerprint !== undefined
                ? { status: "pending", createdAt: now, claimToken, fingerprint }
                : { status: "pending", createdAt: now, claimToken };
            if (!curr || curr.status === "rejected") {
              return pendingRecord;
            }
            // If another execution has been pending for longer than timeoutMs, assume abandoned/crashed
            if (curr.status === "pending" && now - curr.createdAt > timeoutMs) {
              return pendingRecord;
            }
            existingRecord = curr;
            throw IDEMPOTENT_BUSY;
          },
          { upsert: true, ttlMs: pendingTtlMs },
        );
        claimed = true;
      } catch (err: unknown) {
        if (err !== IDEMPOTENT_BUSY) {
          if (!isWriteContentionError(err)) {
            throw err;
          }
        }
      }

      if (claimed) {
        let result: T;
        let finished = false;
        let heartbeatTimer: NodeJS.Timeout | undefined;
        let heartbeatInFlight = false;
        if (timeoutMs >= 75) {
          const heartbeatIntervalMs = Math.max(25, Math.min(Math.floor(timeoutMs / 3), 30_000));
          heartbeatTimer = setInterval(() => {
            if (finished || heartbeatInFlight) return;
            heartbeatInFlight = true;
            targetTable
              .update(
                key,
                (curr) => {
                  if (!curr || curr.status !== "pending" || curr.claimToken !== claimToken) {
                    throw CLAIM_LOST;
                  }
                  return {
                    ...curr,
                    createdAt: Date.now(),
                  };
                },
                { ttlMs: pendingTtlMs },
              )
              .catch(() => {})
              .finally(() => {
                heartbeatInFlight = false;
              });
          }, heartbeatIntervalMs);
          heartbeatTimer.unref?.();
        }
        try {
          result = await fn();
        } catch (err: unknown) {
          finished = true;
          if (heartbeatTimer) {
            clearInterval(heartbeatTimer);
            heartbeatTimer = undefined;
          }
          const msgProp = getErrorMessage(err);
          const rawErrMsg = msgProp !== undefined && msgProp !== null ? String(msgProp) : String(err);
          const errMsg = rawErrMsg.length > MAX_STORED_ERROR_LEN
            ? rawErrMsg.slice(0, MAX_STORED_ERROR_LEN)
            : rawErrMsg;
          const rejectedTtl = Math.min(ttlMs, 10_000);
          // Mark as rejected only if we still own the pending claim
          await targetTable
            .update(
              key,
              (curr) => {
                if (!curr || curr.status !== "pending" || curr.claimToken !== claimToken) {
                  throw CLAIM_LOST;
                }
                return {
                  status: "rejected",
                  error: errMsg,
                  createdAt: Date.now(),
                };
              },
              { ttlMs: rejectedTtl },
            )
            .catch(() => {});
          throw err;
        } finally {
          finished = true;
          if (heartbeatTimer) {
            clearInterval(heartbeatTimer);
            heartbeatTimer = undefined;
          }
        }

        // Persist resolved result outside fn() error handler so a storage failure never marks a succeeded execution as rejected
        await targetTable
          .update(
            key,
            (curr) => {
              if (!curr || curr.status !== "pending" || curr.claimToken !== claimToken) {
                throw CLAIM_LOST;
              }
              return fingerprint !== undefined
                ? {
                    status: "resolved",
                    result,
                    createdAt: Date.now(),
                    fingerprint,
                  }
                : {
                    status: "resolved",
                    result,
                    createdAt: Date.now(),
                  };
            },
            { ttlMs },
          )
          .catch(async (err: unknown) => {
            if (err === CLAIM_LOST) {
              if (strictLease) {
                throw new KvdbIdempotencyError(
                  `Idempotency lease lost for key "${key}" before result could be persisted`,
                );
              }
              return;
            }
            // If persisting the resolved value fails (e.g. non-JSON-serializable result),
            // transition the pending claim to rejected so callers do not stall until timeoutMs.
            const msgProp = getErrorMessage(err);
            const rawErrMsg = msgProp !== undefined && msgProp !== null ? String(msgProp) : String(err);
            const errMsg = rawErrMsg.length > MAX_STORED_ERROR_LEN
              ? rawErrMsg.slice(0, MAX_STORED_ERROR_LEN)
              : rawErrMsg;
            const rejectedTtl = Math.min(ttlMs, 10_000);
            await targetTable
              .update(
                key,
                (curr) => {
                  if (!curr || curr.status !== "pending" || curr.claimToken !== claimToken) {
                    throw CLAIM_LOST;
                  }
                  return {
                    status: "rejected",
                    error: errMsg,
                    createdAt: Date.now(),
                  };
                },
                { ttlMs: rejectedTtl },
              )
              .catch(() => {});
            throw err;
          });
        return result;
      }

      // 3. Competing caller path: verify fingerprint and return if already resolved
      assertFingerprintMatches(existingRecord, fingerprint);
      if (existingRecord?.status === "resolved") {
        return existingRecord.result as T;
      }

      // 4. Poll with jitter until the active execution resolves, fails, becomes stale, aborts, or times out
      while (Date.now() - startTime < timeoutMs) {
        if (signal?.aborted) {
          throw new KvdbIdempotencyError(
            `Idempotent execution for key "${key}" aborted`,
            { cause: signal.reason },
          );
        }
        const remaining = timeoutMs - (Date.now() - startTime);
        if (remaining <= 0) break;
        const jitteredInterval = retryIntervalMs * (Math.random() * 0.5 + 0.75);
        const nextSleep = Math.min(jitteredInterval, remaining);
        await sleepWithAbort(nextSleep, signal);
        if (signal?.aborted) {
          throw new KvdbIdempotencyError(
            `Idempotent execution for key "${key}" aborted`,
            { cause: signal.reason },
          );
        }

        const pollRec = await targetTable.get(key);
        assertFingerprintMatches(pollRec, fingerprint);
        if (pollRec?.status === "resolved") {
          return pollRec.result as T;
        }
        if (Date.now() - startTime >= timeoutMs) {
          break;
        }
        if (
          !pollRec ||
          pollRec.status === "rejected" ||
          (pollRec.status === "pending" && Date.now() - pollRec.createdAt > timeoutMs)
        ) {
          // The previous attempt failed, expired, or stalled past timeoutMs; break out to reclaim
          break;
        }
      }

      const elapsed = Date.now() - startTime;
      if (elapsed >= timeoutMs) {
        throw new KvdbIdempotencyError(
          `Idempotent execution for key "${key}" timed out waiting for concurrent process to finish (${timeoutMs}ms)`,
        );
      }
    }
  }
}
