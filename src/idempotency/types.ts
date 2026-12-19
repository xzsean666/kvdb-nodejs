// Idempotency types (docs/SPEC.md §21)

export interface IdempotentOptions {
  /**
   * Duration in milliseconds to retain the resolved result.
   * Default: 86_400_000ms (24 hours).
   */
  ttlMs?: number;

  /**
   * Maximum wait timeout in milliseconds for concurrent callers waiting for
   * the active task to complete. Default: 10_000ms.
   */
  timeoutMs?: number;

  /**
   * Polling retry interval in milliseconds while waiting for a concurrent task.
   * Default: 100ms.
   */
  retryIntervalMs?: number;

  /**
   * Table name used to store idempotency state records. Default: "_kvdb_idempotency".
   */
  tableName?: string;

  /**
   * Optional request fingerprint (e.g., SHA-256 of normalized request payload).
   * If an existing pending or resolved record carries a stored fingerprint that
   * differs from the caller's fingerprint, `KvdbIdempotencyError` is thrown.
   */
  fingerprint?: string;

  /**
   * When `true`, throws `KvdbIdempotencyError` if this executor loses its claim
   * before persisting the resolved result (e.g., after stalling past `timeoutMs`).
   * Default: `true`.
   */
  strictLease?: boolean;

  /**
   * Optional AbortSignal to cancel waiting for an in-flight duplicate execution.
   * Throws `KvdbIdempotencyError` if aborted while waiting.
   */
  signal?: AbortSignal;
}

export type IdempotencyStatus = "pending" | "resolved" | "rejected";

export interface IdempotencyRecord<T = unknown> {
  status: IdempotencyStatus;
  result?: T;
  error?: string;
  createdAt: number;
  claimToken?: string;
  fingerprint?: string;
}
