// Distributed Lock and Mutex implementation (docs/SPEC.md §18)
import { randomUUID } from "node:crypto";
import type { KVDB } from "../core/kvdb.js";
import type { Table } from "../core/table.js";
import { KvdbConnectionError, KvdbLockError } from "../core/errors.js";
import type { LockHandle, LockOptions, LockRecord } from "./types.js";

const DEFAULT_LOCK_TABLE = "_kvdb_locks";
const DEFAULT_TTL_MS = 10_000;
const DEFAULT_WAIT_TIMEOUT_MS = 5_000;
const DEFAULT_RETRY_INTERVAL_MS = 100;

const LOCK_BUSY = Symbol("kvdb.lock.busy");
const LOCK_NOT_OWNER = Symbol("kvdb.lock.notOwner");
const LOCK_LOST = Symbol("kvdb.lock.lost");

export class LockManager {
  private readonly db: KVDB;
  private readonly lockTable: Table<LockRecord>;
  private readonly metrics: KVDB["metrics"];

  constructor(db: KVDB, tableName: string = DEFAULT_LOCK_TABLE) {
    this.db = db;
    this.lockTable = db.table<LockRecord>(tableName, { autoBatch: false, cache: false, internal: true });
    this.metrics = db.metrics;
  }

  /**
   * Acquire a distributed lock. Returns a `LockHandle` if acquired, or `null`
   * if the lock could not be obtained within `waitTimeoutMs`.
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

    const token = randomUUID();
    const startTime = Date.now();
    let contended = false;
    const driver = await this.lockTable.getDriver();
    const useNativeRedis = Boolean(
      driver.nativeAcquireLock && driver.nativeExtendLock && driver.nativeReleaseLock,
    );
    const physKey = useNativeRedis ? this.lockTable.resolvePhysicalKey(key) : "";

    while (true) {
      const now = Date.now();
      let acquired = false;
      let acquiredAt = now;
      let expiresAt = now + ttlMs;

      if (useNativeRedis) {
        acquired = await driver.nativeAcquireLock!(physKey, token, ttlMs);
        if (acquired) {
          acquiredAt = Date.now();
          expiresAt = acquiredAt + ttlMs;
        }
      } else {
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
              return {
                token,
                acquiredAt: currentTime,
                expiresAt,
              };
            },
            { upsert: true, ttlMs },
          );
          acquired = true;
        } catch (err: unknown) {
          if (err !== LOCK_BUSY) {
            const isContention =
              err instanceof KvdbConnectionError && err.message.includes("write contention");
            if (!isContention) {
              throw err;
            }
          }
        }
      }

      if (acquired) {
        this.metrics.recordLock(true, contended);
        let active = true;
        let heartbeatTimer: NodeJS.Timeout | undefined;
        let extendQueue: Promise<boolean> = Promise.resolve(true);

        const release = async (): Promise<boolean> => {
          if (!active) return false;
          active = false;
          if (heartbeatTimer) {
            clearInterval(heartbeatTimer);
            heartbeatTimer = undefined;
          }
          // Wait for any in-flight extend to settle before deleting/releasing the lock
          await extendQueue.catch(() => false);

          if (useNativeRedis) {
            try {
              return await driver.nativeReleaseLock!(physKey, token);
            } catch {
              return false;
            }
          }

          if (driver.transaction) {
            try {
              return await this.db.transaction(async () => {
                const curr = await this.lockTable.get(key);
                if (!curr || curr.token !== token) {
                  return false;
                }
                return this.lockTable.delete(key);
              });
            } catch {
              return false;
            }
          }

          try {
            await this.lockTable.update(
              key,
              (curr) => {
                if (curr && curr.token === token) {
                  return { ...curr, expiresAt: 0 };
                }
                throw LOCK_NOT_OWNER;
              },
              { ttlMs: 1 },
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
              active = false;
              if (heartbeatTimer) {
                clearInterval(heartbeatTimer);
                heartbeatTimer = undefined;
              }
              return false;
            } catch {
              if (Date.now() >= expiresAt) {
                active = false;
                if (heartbeatTimer) {
                  clearInterval(heartbeatTimer);
                  heartbeatTimer = undefined;
                }
              }
              return false;
            }
          }

          let committedExp = expiresAt;
          let lockLost = false;
          try {
            await this.lockTable.update(
              key,
              (curr) => {
                const nowTime = Date.now();
                if (
                  active &&
                  curr &&
                  curr.token === token &&
                  typeof curr.expiresAt === "number" &&
                  curr.expiresAt > nowTime
                ) {
                  committedExp = nowTime + additionalTtlMs;
                  return { ...curr, expiresAt: committedExp };
                }
                lockLost = true;
                throw LOCK_LOST;
              },
              { ttlMs: additionalTtlMs },
            );
            if (!active) {
              return false;
            }
            expiresAt = Math.max(expiresAt, committedExp);
            return true;
          } catch {
            if (lockLost || Date.now() >= expiresAt) {
              active = false;
              if (heartbeatTimer) {
                clearInterval(heartbeatTimer);
                heartbeatTimer = undefined;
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
          acquiredAt,
          get expiresAt() {
            return expiresAt;
          },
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
      if (nextSleep > 0) {
        await new Promise((resolve) => setTimeout(resolve, nextSleep));
      }
    }
  }

  /**
   * Execute an async function within a distributed lock scope.
   * Automatically acquires the lock, sustains it via heartbeat, and ensures
   * release in a `finally` block.
   */
  async withLock<T>(
    key: string,
    fn: (handle: LockHandle) => Promise<T>,
    options: LockOptions = {},
  ): Promise<T> {
    const handle = await this.acquireLock(key, options);
    if (!handle) {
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
