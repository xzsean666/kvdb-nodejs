// Distributed Lock & Mutex types (docs/SPEC.md §18)

export type LockLossReason = "expired" | "stolen" | "error";

export interface LockOptions {
  /**
   * Lock lease TTL in milliseconds. The lock automatically expires if not
   * renewed or released. Default: 10,000ms.
   */
  ttlMs?: number;

  /**
   * Maximum wait timeout in milliseconds when competing for a held lock.
   * If set to 0, behaves as a non-blocking try-lock. Default: 5,000ms.
   */
  waitTimeoutMs?: number;

  /**
   * Polling retry interval in milliseconds while waiting for a lock.
   * Default: 100ms.
   */
  retryIntervalMs?: number;

  /**
   * Whether to periodically extend the lock's TTL while the lock handle
   * is active (auto-heartbeat). Default: true.
   */
  autoHeartbeat?: boolean;

  /**
   * Optional callback invoked once if an active lock lease is lost due to
   * expiration, takeover by another owner, or repeated renewal errors past expiry.
   */
  onLost?: (reason: LockLossReason, err?: unknown) => void;

  /**
   * Optional AbortSignal to cancel waiting for lock acquisition.
   * If aborted while waiting, `acquireLock` returns `null` immediately and
   * `withLock` throws `KvdbLockError`.
   */
  signal?: AbortSignal;
}

export interface LockHandle {
  readonly key: string;
  readonly token: string;
  /**
   * Monotonically increasing fencing token assigned on acquisition.
   * Downstream systems can compare this number to reject writes from stale lock holders.
   */
  readonly fencingToken: number;
  readonly acquiredAt: number;
  readonly expiresAt: number;
  /**
   * Aborted immediately if the active lock lease is lost (e.g., heartbeat detects
   * expiry, takeover, or fails past expiry). NOT aborted on normal `release()`.
   */
  readonly signal: AbortSignal;

  /**
   * Manually extend the lease TTL.
   */
  extend(additionalTtlMs?: number): Promise<boolean>;

  /**
   * Release the lock. Safe against releasing locks acquired by other processes
   * by verifying the owner token.
   */
  release(): Promise<boolean>;

  /** Automatic release hook for `await using lock = ...`. */
  [Symbol.asyncDispose](): Promise<void>;
}

export interface LockRecord {
  token: string;
  acquiredAt: number;
  expiresAt: number;
  fencingToken?: number;
}
