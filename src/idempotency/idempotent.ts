// Idempotency execution guard (docs/SPEC.md §21)
import { randomUUID } from "node:crypto";
import type { KVDB } from "../core/kvdb.js";
import type { Table } from "../core/table.js";
import { KvdbConnectionError, KvdbIdempotencyError } from "../core/errors.js";
import type { IdempotentOptions, IdempotencyRecord } from "./types.js";

const DEFAULT_IDEMPOTENCY_TABLE = "_kvdb_idempotency";
const DEFAULT_TTL_MS = 86_400_000; // 24 hours
const DEFAULT_TIMEOUT_MS = 10_000;
const DEFAULT_RETRY_INTERVAL_MS = 100;
const MAX_CUSTOM_TABLES = 100;
const MAX_STORED_ERROR_LEN = 512;

function getErrorMessage(err: unknown): unknown {
  if (err && typeof err === "object" && "message" in err) {
    return (err as { message?: unknown }).message;
  }
  return undefined;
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
    if (!Number.isFinite(ttlMs) || ttlMs <= 0) {
      throw new KvdbIdempotencyError("Idempotency ttlMs must be a positive finite number");
    }
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      throw new KvdbIdempotencyError("Idempotency timeoutMs must be a positive finite number");
    }
    if (!Number.isFinite(retryIntervalMs) || retryIntervalMs <= 0) {
      throw new KvdbIdempotencyError("Idempotency retryIntervalMs must be a positive finite number");
    }
    const targetTable = this.getTable(options.tableName);
    const pendingTtlMs = Math.max(ttlMs, timeoutMs + 5000);
    const startTime = Date.now();

    while (true) {
      // 1. Fast read path: if already resolved, return immediately without write contention
      const cached = await targetTable.get(key);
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
            const now = Date.now();
            if (!curr || curr.status === "rejected") {
              return { status: "pending", createdAt: now, claimToken };
            }
            // If another execution has been pending for longer than timeoutMs, assume abandoned/crashed
            if (curr.status === "pending" && now - curr.createdAt > timeoutMs) {
              return { status: "pending", createdAt: now, claimToken };
            }
            existingRecord = curr;
            throw new Error("__KVDB_IDEMPOTENT_BUSY__");
          },
          { upsert: true, ttlMs: pendingTtlMs },
        );
        claimed = true;
      } catch (err: unknown) {
        if (getErrorMessage(err) !== "__KVDB_IDEMPOTENT_BUSY__") {
          const isContention =
            err instanceof KvdbConnectionError && err.message.includes("write contention");
          if (!isContention) {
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
                    throw new Error("__KVDB_CLAIM_LOST__");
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
                  throw new Error("__KVDB_CLAIM_LOST__");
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
                throw new Error("__KVDB_CLAIM_LOST__");
              }
              return {
                status: "resolved",
                result,
                createdAt: Date.now(),
              };
            },
            { ttlMs },
          )
          .catch((err: unknown) => {
            if (getErrorMessage(err) !== "__KVDB_CLAIM_LOST__") throw err;
          });
        return result;
      }

      // 3. Competing caller path: if existing execution was resolved, return result
      if (existingRecord?.status === "resolved") {
        return existingRecord.result as T;
      }

      // 4. Poll until the active execution resolves, fails, becomes stale, or times out
      while (Date.now() - startTime < timeoutMs) {
        const remaining = timeoutMs - (Date.now() - startTime);
        if (remaining <= 0) break;
        const nextSleep = Math.min(retryIntervalMs, remaining);
        if (nextSleep > 0) {
          await new Promise((resolve) => setTimeout(resolve, nextSleep));
        }

        const pollRec = await targetTable.get(key);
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
