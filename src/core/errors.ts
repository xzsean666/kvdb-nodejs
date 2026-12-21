// Named, discriminable error types (docs/SPEC.md §11).
//
// Every error carries a stable `code` so callers can branch without string
// matching. Errors are explicit — thrown at the boundary where the problem is
// detected, never swallowed.

/** Coarse-grained error category attached to every {@link KvdbError}. */
export type KvdbErrorCode =
  | "CONNECTION"
  | "QUERY"
  | "SERIALIZATION"
  | "UNSUPPORTED"
  | "CONFIG";

/** Fine-grained error code for precise programmatic branching via {@link isKvdbError}. */
export type KvdbDetailCode =
  | KvdbErrorCode
  | "NOT_FOUND"
  | "CONFLICT"
  | "WRITE_CONTENTION"
  | "TIMEOUT"
  | "LOCK"
  | "RATE_LIMIT"
  | "IDEMPOTENCY"
  | "QUEUE"
  | "SCHEMA"
  | "MIGRATION"
  | "VALIDATION";

/** Base error class for all errors thrown by `kvdb-sdk`. */
export class KvdbError extends Error {
  readonly code: KvdbErrorCode;
  readonly detailCode: KvdbDetailCode;

  constructor(
    code: KvdbErrorCode,
    message: string,
    options?: { cause?: unknown; detailCode?: KvdbDetailCode },
  ) {
    super(message, options);
    this.name = "KvdbError";
    this.code = code;
    this.detailCode = options?.detailCode ?? code;
  }
}

/** Connection, closed-instance, or backend transport failure (`code: "CONNECTION"`). */
export class KvdbConnectionError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown; detailCode?: KvdbDetailCode }) {
    super("CONNECTION", message, options);
    this.name = "KvdbConnectionError";
  }
}

/** Query compilation, operator, or execution failure (`code: "QUERY"`). */
export class KvdbQueryError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown; detailCode?: KvdbDetailCode }) {
    super("QUERY", message, options);
    this.name = "KvdbQueryError";
  }
}

/** JSON serialization or deserialization failure (`code: "SERIALIZATION"`). */
export class KvdbSerializationError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("SERIALIZATION", message, options);
    this.name = "KvdbSerializationError";
  }
}

/** Feature not supported by the active database driver (`code: "UNSUPPORTED"`). */
export class KvdbUnsupportedError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("UNSUPPORTED", message, options);
    this.name = "KvdbUnsupportedError";
  }
}

/** Invalid SDK, driver, URL, or option configuration (`code: "CONFIG"`). */
export class KvdbConfigError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown; detailCode?: KvdbDetailCode }) {
    super("CONFIG", message, options);
    this.name = "KvdbConfigError";
  }
}

/** Multi-Key schema validation or missing schema table error (`detailCode: "SCHEMA"`). */
export class KvdbSchemaError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("CONFIG", message, { ...options, detailCode: "SCHEMA" });
    this.name = "KvdbSchemaError";
  }
}

/** Schema evolution / migration failure (`detailCode: "MIGRATION"`). */
export class KvdbMigrationError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("CONFIG", message, { ...options, detailCode: "MIGRATION" });
    this.name = "KvdbMigrationError";
  }
}

/** Task queue or worker lifecycle error (`detailCode: "QUEUE"`). */
export class KvdbQueueError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("QUERY", message, { ...options, detailCode: "QUEUE" });
    this.name = "KvdbQueueError";
  }
}

/** Distributed lock acquisition or lease error (`detailCode: "LOCK"`). */
export class KvdbLockError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("QUERY", message, { ...options, detailCode: "LOCK" });
    this.name = "KvdbLockError";
  }
}

/** Rate limiter validation or contention error (`detailCode: "RATE_LIMIT"`). */
export class KvdbRateLimitError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("QUERY", message, { ...options, detailCode: "RATE_LIMIT" });
    this.name = "KvdbRateLimitError";
  }
}

/** Idempotency lease, fingerprint, or timeout error (`detailCode: "IDEMPOTENCY"`). */
export class KvdbIdempotencyError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("QUERY", message, { ...options, detailCode: "IDEMPOTENCY" });
    this.name = "KvdbIdempotencyError";
  }
}

/** Missing record error thrown by `getOrThrow()` (`detailCode: "NOT_FOUND"`). */
export class KvdbNotFoundError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("QUERY", message, { ...options, detailCode: "NOT_FOUND" });
    this.name = "KvdbNotFoundError";
  }
}

/** Primary-key or unique-constraint conflict error (`detailCode: "CONFLICT"`). */
export class KvdbConflictError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("QUERY", message, { ...options, detailCode: "CONFLICT" });
    this.name = "KvdbConflictError";
  }
}

/** Operation or connection timeout error (`detailCode: "TIMEOUT"`). */
export class KvdbTimeoutError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("CONNECTION", message, { ...options, detailCode: "TIMEOUT" });
    this.name = "KvdbTimeoutError";
  }
}

/** Type guard to discriminate KVDB errors optionally by coarse `code` or fine-grained `detailCode`. */
export function isKvdbError(
  err: unknown,
  codeOrDetail?: KvdbErrorCode | KvdbDetailCode,
): err is KvdbError {
  if (!(err instanceof KvdbError)) return false;
  if (codeOrDetail === undefined) return true;
  return err.code === codeOrDetail || err.detailCode === codeOrDetail;
}

/**
 * Returns true if `err` represents optimistic/CAS write contention or a transient
 * duplicate/deadlock conflict from any supported database driver.
 */
export function isWriteContentionError(err: unknown): boolean {
  if (err instanceof KvdbError) {
    if (err.detailCode === "WRITE_CONTENTION" || err.detailCode === "CONFLICT") {
      return true;
    }
    if (
      err instanceof KvdbConnectionError &&
      (err.message.includes("write contention") || err.message.includes("insert contention"))
    ) {
      return true;
    }
  }
  if (typeof err === "object" && err !== null) {
    const rec = err as { code?: unknown; errno?: unknown; errcode?: unknown; message?: unknown };
    const code = rec.code;
    const errno = rec.errno;
    const errcode = rec.errcode;
    if (
      code === "40001" ||
      code === "40P01" ||
      code === "23505" ||
      code === "ER_DUP_ENTRY" ||
      code === "ER_LOCK_DEADLOCK" ||
      code === "ER_LOCK_WAIT_TIMEOUT" ||
      code === "SQLITE_BUSY" ||
      code === "SQLITE_LOCKED" ||
      errno === 1062 ||
      errno === 1213 ||
      errno === 1205 ||
      errcode === 5 ||
      errcode === 6 ||
      code === 11000 ||
      code === 112
    ) {
      return true;
    }
    if (
      code === "ERR_SQLITE_ERROR" &&
      typeof rec.message === "string" &&
      (rec.message.includes("database is locked") || rec.message.includes("database table is locked"))
    ) {
      return true;
    }
  }
  return false;
}

