// Named, discriminable error types (docs/SPEC.md §11).
//
// Every error carries a stable `code` so callers can branch without string
// matching. Errors are explicit — thrown at the boundary where the problem is
// detected, never swallowed.

export type KvdbErrorCode =
  | "CONNECTION"
  | "QUERY"
  | "SERIALIZATION"
  | "UNSUPPORTED"
  | "CONFIG";

export type KvdbDetailCode =
  | KvdbErrorCode
  | "NOT_FOUND"
  | "CONFLICT"
  | "TIMEOUT"
  | "LOCK"
  | "RATE_LIMIT"
  | "IDEMPOTENCY"
  | "QUEUE"
  | "SCHEMA"
  | "MIGRATION"
  | "VALIDATION";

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

export class KvdbConnectionError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown; detailCode?: KvdbDetailCode }) {
    super("CONNECTION", message, options);
    this.name = "KvdbConnectionError";
  }
}

export class KvdbQueryError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown; detailCode?: KvdbDetailCode }) {
    super("QUERY", message, options);
    this.name = "KvdbQueryError";
  }
}

export class KvdbSerializationError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("SERIALIZATION", message, options);
    this.name = "KvdbSerializationError";
  }
}

export class KvdbUnsupportedError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("UNSUPPORTED", message, options);
    this.name = "KvdbUnsupportedError";
  }
}

export class KvdbConfigError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown; detailCode?: KvdbDetailCode }) {
    super("CONFIG", message, options);
    this.name = "KvdbConfigError";
  }
}

export class KvdbSchemaError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("CONFIG", message, { ...options, detailCode: "SCHEMA" });
    this.name = "KvdbSchemaError";
  }
}

export class KvdbMigrationError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("CONFIG", message, { ...options, detailCode: "MIGRATION" });
    this.name = "KvdbMigrationError";
  }
}

export class KvdbQueueError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("QUERY", message, { ...options, detailCode: "QUEUE" });
    this.name = "KvdbQueueError";
  }
}

export class KvdbLockError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("QUERY", message, { ...options, detailCode: "LOCK" });
    this.name = "KvdbLockError";
  }
}

export class KvdbRateLimitError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("QUERY", message, { ...options, detailCode: "RATE_LIMIT" });
    this.name = "KvdbRateLimitError";
  }
}

export class KvdbIdempotencyError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("QUERY", message, { ...options, detailCode: "IDEMPOTENCY" });
    this.name = "KvdbIdempotencyError";
  }
}

export class KvdbNotFoundError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("QUERY", message, { ...options, detailCode: "NOT_FOUND" });
    this.name = "KvdbNotFoundError";
  }
}

export class KvdbConflictError extends KvdbError {
  constructor(message: string, options?: { cause?: unknown }) {
    super("QUERY", message, { ...options, detailCode: "CONFLICT" });
    this.name = "KvdbConflictError";
  }
}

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

