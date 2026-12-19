// Chunked Blob Storage types (docs/SPEC.md §26)

export interface BlobMeta {
  readonly key: string;
  readonly size: number;
  readonly chunkSize: number;
  readonly totalChunks: number;
  readonly contentType?: string;
  readonly createdAt: number;
  readonly version?: string;
  /** SHA-256 hex digest of the full blob payload. */
  readonly checksum?: string;
}

export interface BlobOptions {
  /**
   * Slice chunk size in bytes. Default: 262,144 (256KB).
   */
  chunkSize?: number;

  /**
   * MIME content type (e.g. "application/pdf", "image/png").
   */
  contentType?: string;

  /**
   * Optional TTL for the blob in milliseconds.
   */
  ttlMs?: number;

  /**
   * Maximum allowed blob size in bytes before rejecting with KvdbError.
   * Default: 100 MB (104,857,600 bytes). Set 0 or Infinity to disable limit.
   */
  maxBlobSize?: number;

  /**
   * Skip populating the in-memory/tiered point cache for individual blob chunks.
   * Default: true (prevents large blobs from evicting hot application keys).
   */
  bypassCache?: boolean;
}
