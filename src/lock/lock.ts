// Distributed Lock and Mutex implementation (docs/SPEC.md §18)
import { randomUUID } from "node:crypto";
import type { KVDB } from "../core/kvdb.js";
import type { Table } from "../core/table.js";
import { KvdbLockError, isWriteContentionError } from "../core/errors.js";
import type { LockHandle, LockLossReason, LockOptions, LockRecord } from "./types.js";

const DEFAULT_LOCK_TABLE = "_kvdb_locks";
const DEFAULT_TTL_MS = 10_000;
const DEFAULT_WAIT_TIMEOUT_MS = 5_000;
const DEFAULT_RETRY_INTERVAL_MS = 100;
// Retain released/expired lock metadata long enough for monotonic fencing tokens
// to survive lease expiry and handoffs without growing unbounded forever.
const FENCING_RETENTION_MS = 86_400_000;

const LOCK_BUSY = Symbol("kvdb.lock.busy");
const LOCK_NOT_OWNER = Symbol("kvdb.lock.notOwner");
const LOCK_LOST = Symbol("kvdb.lock.lost");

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

export class LockManager {
  private readonly lockTable: Table<LockRecord>;
  private readonly metrics: KVDB["metrics"];
  // Fallback monotonic sequence for native Redis 1-RTT lock fast-path (nativeAcquireLock returns boolean only).
  private localRedisFencingSeq = 0;

  constructor(db: KVDB, tableName: string = DEFAULT_LOCK_TABLE) {
    this.lockTable = db.table<LockRecord>(tableName, { autoBatch: false, cache: false, internal: true });
    this.metrics = db.metrics;
  }

  /**
   * Acquire a distributed lock. Returns a `LockHandle` if acquired, or `null`
   * if the lock could not be obtained within `waitTimeoutMs` or `options.signal` aborted.
   */
  async acquireLock(key: string, options: LockOptions = {}): Promise<LockHandle | null> {
    const ttlMs = options.ttlMs ?? DEFAULT_TTL_MS;
    const waitTimeoutMs = options.waitTimeoutMs ?? DEFAULT_WAIT_TIMEOUT_MS;
    const retryIntervalMs = options.retryIntervalMs ?? DEFAULT_RETRY_INTERVAL_MS;
    const autoHeartbeat = options.autoHeartbeat ?? true;

    if (!Number.isFinite(ttlMs) || ttlMs <= 0) {
      throw new KvdbLockError("Lock ttlMs must be a positive finite number");
    }
    if (!Number.isFinite(waitTimeoutMs) || waitTimeoutMs < 0) {
      throw new KvdbLockError("Lock waitTimeoutMs must be a non-negative finite number");
    }
    if (!Number.isFinite(retryIntervalMs) || retryIntervalMs <= 0) {
      throw new KvdbLockError("Lock retryIntervalMs must be a positive finite number");
    }

    if (options.signal?.aborted) {
      this.metrics.recordLock(false, false);
      return null;
    }

    const token = randomUUID();
    const startTime = Date.now();
    let contended = false;
    const driver = await this.lockTable.getDriver();
    const useNativeRedis = Boolean(
      (driver.nativeAcquireLockWithFence || driver.nativeAcquireLock) &&
      driver.nativeExtendLock &&
      driver.nativeReleaseLock,
    );
    const physKey = useNativeRedis ? this.lockTable.resolvePhysicalKey(key) : "";

    while (true) {
      if (options.signal?.aborted) {
        this.metrics.recordLock(false, contended);
        return null;
      }

      const now = Date.now();
      let acquired = false;
      let acquiredAt = now;
      let expiresAt = now + ttlMs;
      let fencingToken = 0;

      if (useNativeRedis) {
        if (driver.nativeAcquireLockWithFence) {
          const fence = await driver.nativeAcquireLockWithFence(
            physKey,
            token,
            ttlMs,
            FENCING_RETENTION_MS,
          );
          if (fence !== null && fence > 0) {
            acquired = true;
            acquiredAt = Date.now();
            expiresAt = acquiredAt + ttlMs;
            fencingToken = fence;
          }
        } else {
          acquired = await driver.nativeAcquireLock!(physKey, token, ttlMs);
          if (acquired) {
            acquiredAt = Date.now();
            expiresAt = acquiredAt + ttlMs;
            fencingToken = ++this.localRedisFencingSeq;
          }
        }
      } else {
        const recordTtlMs = Math.max(ttlMs * 2, FENCING_RETENTION_MS);
        try {
          await this.lockTable.update(
            key,
            (curr) => {
              const currentTime = Date.now();
              if (curr && typeof curr.expiresAt === "number" && curr.expiresAt > currentTime) {
                // Held by an active process
                throw LOCK_BUSY;
              }
              acquiredAt = currentTime;
              expiresAt = currentTime + ttlMs;
              const prevFence =
                curr && typeof curr.fencingToken === "number" && Number.isFinite(curr.fencingToken)
                  ? curr.fencingToken
                  : 0;
              fencingToken = prevFence + 1;
              return {
                token,
                acquiredAt: currentTime,
                expiresAt,
                fencingToken,
              };
            },
            { upsert: true, ttlMs: recordTtlMs },
          );
          acquired = true;
        } catch (err: unknown) {
          if (err !== LOCK_BUSY) {
            if (!isWriteContentionError(err)) {
              throw err;
            }
          }
        }
      }

      if (acquired) {
        this.metrics.recordLock(true, contended);
        let active = true;
        let lost = false;
        let heartbeatTimer: NodeJS.Timeout | undefined;
        let extendQueue: Promise<boolean> = Promise.resolve(true);
        const abortController = new AbortController();

        const markLost = (reason: LockLossReason, err?: unknown): void => {
          if (lost) return;
          lost = true;
          active = false;
          if (heartbeatTimer) {
            clearInterval(heartbeatTimer);
            heartbeatTimer = undefined;
          }
          if (!abortController.signal.aborted) {
            const abortErr =
              err instanceof Error
                ? err
                : new KvdbLockError(`Lock "${key}" lost (${reason})`);
            abortController.abort(abortErr);
          }
          if (options.onLost) {
            try {
              options.onLost(reason, err);
            } catch {
              // Isolate user callback errors from heartbeat/extend teardown
            }
          }
        };

        const release = async (): Promise<boolean> => {
          if (!active) return false;
          active = false;
          if (heartbeatTimer) {
            clearInterval(heartbeatTimer);
            heartbeatTimer = undefined;
          }
          // Wait for any in-flight extend to settle before releasing the lock
          await extendQueue.catch(() => false);

          if (useNativeRedis) {
            try {
              return await driver.nativeReleaseLock!(physKey, token);
            } catch {
              return false;
            }
          }

          try {
            // Preserve fencingToken as a tombstone with expiresAt: 0 so subsequent
            // acquisitions keep monotonically increasing fencing tokens per key.
            await this.lockTable.update(
              key,
              (curr) => {
                const nowTime = Date.now();
                if (
                  curr &&
                  curr.token === token &&
                  typeof curr.expiresAt === "number" &&
                  curr.expiresAt > nowTime
                ) {
                  return {
                    token: "",
                    acquiredAt: curr.acquiredAt,
                    expiresAt: 0,
                    fencingToken: curr.fencingToken ?? fencingToken,
                  };
                }
                throw LOCK_NOT_OWNER;
              },
              { ttlMs: Math.max(ttlMs * 2, FENCING_RETENTION_MS) },
            );
            return true;
          } catch {
            return false;
          }
        };

        const runExtend = async (additionalTtlMs: number): Promise<boolean> => {
          if (!active) return false;
          if (!Number.isFinite(additionalTtlMs) || additionalTtlMs <= 0) {
            return false;
          }
          if (useNativeRedis) {
            try {
              const ok = await driver.nativeExtendLock!(physKey, token, additionalTtlMs);
              if (ok) {
                if (active) {
                  expiresAt = Math.max(expiresAt, Date.now() + additionalTtlMs);
                  return true;
                }
                return false;
              }
              if (active) {
                const reason: LockLossReason = Date.now() >= expiresAt ? "expired" : "stolen";
                markLost(reason);
              }
              return false;
            } catch (err: unknown) {
              if (active && Date.now() >= expiresAt) {
                markLost("error", err);
              }
              return false;
            }
          }

          let committedExp = expiresAt;
          let lossReason: LockLossReason | undefined;
          try {
            await this.lockTable.update(
              key,
              (curr) => {
                const nowTime = Date.now();
                if (!active) {
                  throw LOCK_LOST;
                }
                if (!curr || curr.token !== token) {
                  lossReason = !curr && nowTime >= expiresAt ? "expired" : "stolen";
                  throw LOCK_LOST;
                }
                if (typeof curr.expiresAt !== "number" || curr.expiresAt <= nowTime) {
                  lossReason = "expired";
                  throw LOCK_LOST;
                }
                committedExp = nowTime + additionalTtlMs;
                return { ...curr, expiresAt: committedExp };
              },
              { ttlMs: Math.max(additionalTtlMs * 2, FENCING_RETENTION_MS) },
            );
            if (!active) {
              return false;
            }
            expiresAt = Math.max(expiresAt, committedExp);
            return true;
          } catch (err: unknown) {
            if (active) {
              if (err === LOCK_LOST && lossReason) {
                markLost(lossReason);
              } else if (Date.now() >= expiresAt) {
                markLost("error", err);
              }
            }
            return false;
          }
        };

        const extend = (additionalTtlMs: number = ttlMs): Promise<boolean> => {
          if (!active) return Promise.resolve(false);
          if (!Number.isFinite(additionalTtlMs) || additionalTtlMs <= 0) {
            return Promise.resolve(false);
          }
          const next = extendQueue.then(
            () => runExtend(additionalTtlMs),
            () => runExtend(additionalTtlMs),
          );
          extendQueue = next.catch(() => false);
          return next;
        };

        if (autoHeartbeat && ttlMs >= 30) {
          const interval = Math.max(10, Math.min(Math.floor(ttlMs / 3), 30_000));
          let heartbeatInFlight = false;
          heartbeatTimer = setInterval(() => {
            if (!active || heartbeatInFlight) return;
            // Avoid shrinking a longer manual extend() down to ttlMs
            if (expiresAt - Date.now() > ttlMs) return;
            heartbeatInFlight = true;
            extend(ttlMs)
              .catch(() => {})
              .finally(() => {
                heartbeatInFlight = false;
              });
          }, interval);
          heartbeatTimer.unref?.();
        }

        const handle: LockHandle = {
          key,
          token,
          fencingToken,
          acquiredAt,
          get expiresAt() {
            return expiresAt;
          },
          signal: abortController.signal,
          extend,
          release,
          async [Symbol.asyncDispose]() {
            await release().catch(() => {});
          },
        };

        return handle;
      }

      contended = true;
      const elapsed = Date.now() - startTime;
      if (elapsed >= waitTimeoutMs) {
        this.metrics.recordLock(false, contended);
        return null;
      }

      const nextSleep = Math.min(retryIntervalMs, waitTimeoutMs - elapsed);
      await sleepWithAbort(nextSleep, options.signal);
    }
  }

  /**
   * Execute an async function within a distributed lock scope.
   * Automatically acquires the lock, sustains it via heartbeat, and ensures
   * release in a `finally` block.
   */
  async withLock<T>(
    key: string,
    fn: (handle: LockHandle) => Promise<T> | T,
    options: LockOptions = {},
  ): Promise<T> {
    const handle = await this.acquireLock(key, options);
    if (!handle) {
      if (options.signal?.aborted) {
        throw new KvdbLockError(
          `Lock acquisition for key "${key}" aborted`,
          { cause: options.signal.reason },
        );
      }
      const waitTimeoutMs = options.waitTimeoutMs ?? DEFAULT_WAIT_TIMEOUT_MS;
      throw new KvdbLockError(
        `Failed to acquire lock for key "${key}" within ${waitTimeoutMs}ms`,
      );
    }

    try {
      return await fn(handle);
    } finally {
      await handle.release().catch(() => {});
    }
  }
}
