// Chunked Blob Storage implementation (docs/SPEC.md §26)
import { createHash, randomUUID } from "node:crypto";
import type { Table } from "../core/table.js";
import type { BlobMeta, BlobOptions } from "./types.js";
import { KvdbError, KvdbSerializationError } from "../core/errors.js";

const DEFAULT_CHUNK_SIZE = 262_144; // 256 KB
const DEFAULT_MAX_BLOB_SIZE = 100 * 1024 * 1024; // 100 MB
const DEFAULT_GC_GRACE_MS = 5 * 60_000; // 5 minutes
const GC_BATCH_SIZE = 200;
const MAX_UPLOAD_CONCURRENCY = 4;
const MAX_CHUNKS_SAFETY_CAP = 100_000;
const VERSIONED_CHUNK_RE = /^_blob:(.+):v:([^:]+):chunk:\d+$/;
const LEGACY_CHUNK_RE = /^_blob:(.+):chunk:\d+$/;
const TIMESTAMPED_VERSION_RE =
  /^(\d{10,16})-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function makeBlobVersion(now: number): string {
  return `${now}-${randomUUID()}`;
}

function parseVersionTimestamp(version: string | undefined): number | undefined {
  if (!version) return undefined;
  const match = TIMESTAMPED_VERSION_RE.exec(version);
  if (!match) return undefined;
  const ts = Number(match[1]);
  return Number.isSafeInteger(ts) && ts > 0 ? ts : undefined;
}

function chunkKey(key: string, index: number, version?: string): string {
  return version ? `_blob:${key}:v:${version}:chunk:${index}` : `_blob:${key}:chunk:${index}`;
}

function buildChunkKeys(key: string, totalChunks: number, version?: string): string[] {
  return Array.from({ length: totalChunks }, (_, i) => chunkKey(key, i, version));
}

function validateBlobKey(key: string): void {
  if (typeof key !== "string" || key.length === 0) {
    throw new KvdbError("CONFIG", "Blob key must be a non-empty string");
  }
}

function assertBlobSupported(table: { readonly softDeleteEnabled: boolean }): void {
  if (table.softDeleteEnabled) {
    throw new KvdbError(
      "CONFIG",
      "BlobStorage is not supported on tables with softDelete enabled",
    );
  }
}

function validateBlobOptions(options: BlobOptions): {
  chunkSize: number;
  maxBlobSize: number;
  skipCache: boolean;
} {
  const maxBlobSize =
    options.maxBlobSize !== undefined ? options.maxBlobSize : DEFAULT_MAX_BLOB_SIZE;
  if (Number.isNaN(maxBlobSize) || maxBlobSize < 0) {
    throw new KvdbError("CONFIG", `Invalid maxBlobSize: ${maxBlobSize}`);
  }
  const chunkSize = options.chunkSize !== undefined ? options.chunkSize : DEFAULT_CHUNK_SIZE;
  if (!Number.isSafeInteger(chunkSize) || chunkSize <= 0) {
    throw new KvdbError("CONFIG", `chunkSize must be a positive safe integer, got ${chunkSize}`);
  }
  if (
    options.ttlMs !== undefined &&
    (typeof options.ttlMs !== "number" || !Number.isFinite(options.ttlMs) || options.ttlMs <= 0)
  ) {
    throw new KvdbError("CONFIG", `ttlMs must be a positive finite number, got ${options.ttlMs}`);
  }
  return {
    chunkSize,
    maxBlobSize,
    skipCache: options.bypassCache ?? true,
  };
}

function validChunkCount(totalChunks: number): number {
  return Number.isSafeInteger(totalChunks) &&
    totalChunks > 0 &&
    totalChunks <= MAX_CHUNKS_SAFETY_CAP
    ? totalChunks
    : 0;
}

function computeRemainingTtl(expiresAt: number | undefined): number | undefined {
  if (expiresAt === undefined || !Number.isFinite(expiresAt)) return undefined;
  return Math.max(1, expiresAt - Date.now());
}

export class BlobStorage {
  /**
   * Slice and write a large data payload into chunked storage with versioned chunks
   * so overwrites never tear concurrent reads and orphaned chunks are cleaned up.
   */
  static async putBlob<V, C extends Record<string, unknown>>(
    table: Table<V, C>,
    key: string,
    data: Buffer | Uint8Array | string,
    options: BlobOptions = {},
  ): Promise<BlobMeta> {
    assertBlobSupported(table);
    validateBlobKey(key);

    const buffer = typeof data === "string"
      ? Buffer.from(data, "utf8")
      : Buffer.isBuffer(data)
        ? data
        : Buffer.from(data.buffer, data.byteOffset, data.byteLength);

    const { chunkSize, maxBlobSize, skipCache } = validateBlobOptions(options);
    if (maxBlobSize > 0 && Number.isFinite(maxBlobSize) && buffer.length > maxBlobSize) {
      throw new KvdbError(
        "CONFIG",
        `Blob size ${buffer.length} bytes exceeds maximum allowed limit of ${maxBlobSize} bytes`,
      );
    }

    const totalChunks = buffer.length === 0 ? 1 : Math.ceil(buffer.length / chunkSize);
    if (totalChunks > MAX_CHUNKS_SAFETY_CAP) {
      throw new KvdbError(
        "CONFIG",
        `Blob would require ${totalChunks} chunks, exceeding safety limit ${MAX_CHUNKS_SAFETY_CAP}`,
      );
    }

    const previousMeta = await this.getBlobMeta(table, key);
    const now = Date.now();
    const version = makeBlobVersion(now);
    const checksum = createHash("sha256").update(buffer).digest("hex");
    const expiresAt =
      options.ttlMs !== undefined && Number.isFinite(options.ttlMs)
        ? now + options.ttlMs
        : undefined;

    const meta: BlobMeta = {
      key,
      size: buffer.length,
      chunkSize,
      totalChunks,
      contentType: options.contentType,
      createdAt: now,
      version,
      checksum,
    };

    const writtenChunkKeys: string[] = [];
    let aborted = false;
    let metaWriteAttempted = false;

    const workerCount = Math.min(MAX_UPLOAD_CONCURRENCY, totalChunks);
    let nextChunkIndex = 0;
    const workers = Array.from({ length: workerCount }, async () => {
      while (!aborted) {
        const i = nextChunkIndex++;
        if (i >= totalChunks) break;
        const start = i * chunkSize;
        const end = Math.min(start + chunkSize, buffer.length);
        const slice = buffer.subarray(start, end);
        const cKey = chunkKey(key, i, version);
        writtenChunkKeys.push(cKey);
        // Write chunks with full requested ttlMs so chunk expiry is always >= meta expiry
        await table.set(cKey, slice.toString("base64") as unknown as V, {
          ttlMs: options.ttlMs,
          skipCache,
        });
      }
    });

    try {
      await Promise.all(workers);

      metaWriteAttempted = true;
      await table.set(`_blob:${key}:meta`, meta as unknown as V, {
        ttlMs: computeRemainingTtl(expiresAt) ?? options.ttlMs,
      });
    } catch (err) {
      aborted = true;
      await Promise.allSettled(workers);
      if (writtenChunkKeys.length > 0) {
        let safeToCleanup = !metaWriteAttempted;
        if (metaWriteAttempted) {
          try {
            const currentMeta = await this.getBlobMeta(table, key);
            safeToCleanup = currentMeta?.version !== version;
          } catch {
            // Read failed: leave chunks intact to avoid corrupting a possibly committed blob
            safeToCleanup = false;
          }
        }
        if (safeToCleanup) {
          await table.deleteMany(writtenChunkKeys).catch(() => {});
        }
      }
      throw err;
    }

    await this.cleanupReplacedVersion(table, key, previousMeta, version);
    return meta;
  }

  /**
   * Stream a large payload into chunked storage without holding the entire Buffer in memory.
   */
  static async putBlobStream<V, C extends Record<string, unknown>>(
    table: Table<V, C>,
    key: string,
    stream: AsyncIterable<Buffer | Uint8Array | string>,
    options: BlobOptions = {},
  ): Promise<BlobMeta> {
    assertBlobSupported(table);
    validateBlobKey(key);
    const { chunkSize, maxBlobSize, skipCache } = validateBlobOptions(options);
    const previousMeta = await this.getBlobMeta(table, key);
    const now = Date.now();
    const version = makeBlobVersion(now);
    const hasher = createHash("sha256");
    const expiresAt =
      options.ttlMs !== undefined && Number.isFinite(options.ttlMs)
        ? now + options.ttlMs
        : undefined;

    const writtenChunkKeys: string[] = [];
    const inFlight = new Set<Promise<void>>();
    let firstError: unknown;
    let pendingBuffers: Buffer[] = [];
    let pendingLen = 0;
    let totalBytes = 0;
    let chunkIdx = 0;
    let metaWriteAttempted = false;

    const scheduleSliceUpload = async (slice: Buffer): Promise<void> => {
      if (firstError !== undefined) {
        throw firstError;
      }
      if (chunkIdx >= MAX_CHUNKS_SAFETY_CAP) {
        throw new KvdbError(
          "CONFIG",
          `Blob exceeded safety chunk limit ${MAX_CHUNKS_SAFETY_CAP}`,
        );
      }
      const cKey = chunkKey(key, chunkIdx++, version);
      writtenChunkKeys.push(cKey);
      // Write chunks with full requested ttlMs so chunk expiry is always >= meta expiry
      const task = table
        .set(cKey, slice.toString("base64") as unknown as V, {
          ttlMs: options.ttlMs,
          skipCache,
        })
        .catch((err) => {
          if (firstError === undefined) firstError = err;
        })
        .finally(() => {
          inFlight.delete(task);
        });
      inFlight.add(task);
      if (inFlight.size >= MAX_UPLOAD_CONCURRENCY) {
        await Promise.race(inFlight);
        if (firstError !== undefined) {
          throw firstError;
        }
      }
    };

    try {
      for await (const raw of stream) {
        if (firstError !== undefined) {
          throw firstError;
        }
        const piece = typeof raw === "string"
          ? Buffer.from(raw, "utf8")
          : Buffer.isBuffer(raw)
            ? raw
            : Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength);
        if (piece.length === 0) continue;

        totalBytes += piece.length;
        if (maxBlobSize > 0 && Number.isFinite(maxBlobSize) && totalBytes > maxBlobSize) {
          throw new KvdbError(
            "CONFIG",
            `Blob stream size ${totalBytes} bytes exceeds maximum allowed limit of ${maxBlobSize} bytes`,
          );
        }
        hasher.update(piece);

        pendingBuffers.push(piece);
        pendingLen += piece.length;

        while (pendingLen >= chunkSize) {
          const combined = pendingBuffers.length === 1 ? pendingBuffers[0]! : Buffer.concat(pendingBuffers);
          const slice = combined.subarray(0, chunkSize);
          await scheduleSliceUpload(slice);
          const rest = combined.subarray(chunkSize);
          pendingBuffers = rest.length > 0 ? [rest] : [];
          pendingLen = rest.length;
        }
      }

      if (pendingLen > 0) {
        const tail = pendingBuffers.length === 1 ? pendingBuffers[0]! : Buffer.concat(pendingBuffers);
        await scheduleSliceUpload(tail);
      } else if (chunkIdx === 0) {
        await scheduleSliceUpload(Buffer.alloc(0));
      }

      if (inFlight.size > 0) {
        await Promise.allSettled(Array.from(inFlight));
      }
      if (firstError !== undefined) {
        throw firstError;
      }

      const meta: BlobMeta = {
        key,
        size: totalBytes,
        chunkSize,
        totalChunks: chunkIdx,
        contentType: options.contentType,
        createdAt: now,
        version,
        checksum: hasher.digest("hex"),
      };
      metaWriteAttempted = true;
      await table.set(`_blob:${key}:meta`, meta as unknown as V, {
        ttlMs: computeRemainingTtl(expiresAt) ?? options.ttlMs,
      });
      await this.cleanupReplacedVersion(table, key, previousMeta, version);
      return meta;
    } catch (err) {
      if (inFlight.size > 0) {
        await Promise.allSettled(Array.from(inFlight));
      }
      if (writtenChunkKeys.length > 0) {
        let safeToCleanup = !metaWriteAttempted;
        if (metaWriteAttempted) {
          try {
            const currentMeta = await this.getBlobMeta(table, key);
            safeToCleanup = currentMeta?.version !== version;
          } catch {
            // Read failed: leave chunks intact to avoid corrupting a possibly committed blob
            safeToCleanup = false;
          }
        }
        if (safeToCleanup) {
          await table.deleteMany(writtenChunkKeys).catch(() => {});
        }
      }
      throw err;
    }
  }

  /**
   * Retrieve and reassemble all chunks into a complete Buffer.
   */
  static async getBlob<V, C extends Record<string, unknown>>(
    table: Table<V, C>,
    key: string,
  ): Promise<Buffer | undefined> {
    assertBlobSupported(table);
    validateBlobKey(key);
    const meta = await this.getBlobMeta(table, key);
    if (!meta) return undefined;

    if (
      !Number.isSafeInteger(meta.totalChunks) ||
      meta.totalChunks < 0 ||
      meta.totalChunks > MAX_CHUNKS_SAFETY_CAP
    ) {
      return undefined;
    }

    if (!Number.isSafeInteger(meta.size) || meta.size < 0) {
      throw new KvdbError(
        "QUERY",
        `Corrupted blob "${key}": invalid declared size ${meta.size}`,
      );
    }

    if (meta.size === 0) {
      if (meta.totalChunks > 1) return undefined;
      const empty = Buffer.alloc(0);
      if (meta.checksum !== undefined) {
        const actual = createHash("sha256").update(empty).digest("hex");
        if (actual !== meta.checksum) {
          throw new KvdbSerializationError(
            `Blob "${key}" checksum mismatch: expected ${meta.checksum}, got ${actual}`,
          );
        }
      }
      return empty;
    }

    const chunkKeys = buildChunkKeys(key, meta.totalChunks, meta.version);
    const chunks = await table.getMany(chunkKeys, { skipCache: true });

    const output = Buffer.allocUnsafe(meta.size);
    const hasher = meta.checksum !== undefined ? createHash("sha256") : undefined;
    let offset = 0;

    for (let i = 0; i < chunks.length; i++) {
      const chunkRaw = chunks[i];
      if (typeof chunkRaw !== "string") {
        return undefined;
      }
      const chunkLen = Buffer.byteLength(chunkRaw, "base64");
      if (offset + chunkLen > meta.size) {
        throw new KvdbError(
          "QUERY",
          `Corrupted blob "${key}": decoded chunk ${i} exceeds declared size ${meta.size} bytes`,
        );
      }
      const written = output.write(chunkRaw, offset, chunkLen, "base64");
      if (written !== chunkLen) {
        throw new KvdbError(
          "QUERY",
          `Corrupted blob "${key}": base64 decode mismatch at chunk ${i} (expected ${chunkLen} bytes, wrote ${written})`,
        );
      }
      hasher?.update(output.subarray(offset, offset + written));
      offset += written;
      chunks[i] = undefined;
    }

    if (offset !== meta.size) {
      throw new KvdbError(
        "QUERY",
        `Corrupted blob "${key}": expected ${meta.size} bytes, got ${offset}`,
      );
    }

    if (hasher) {
      const actual = hasher.digest("hex");
      if (actual !== meta.checksum) {
        throw new KvdbSerializationError(
          `Blob "${key}" checksum mismatch: expected ${meta.checksum}, got ${actual}`,
        );
      }
    }

    return output;
  }

  /**
   * Stream chunks of a stored blob sequentially without buffering the entire payload in memory.
   */
  static async *getBlobStream<V, C extends Record<string, unknown>>(
    table: Table<V, C>,
    key: string,
  ): AsyncGenerator<Buffer, void, unknown> {
    assertBlobSupported(table);
    validateBlobKey(key);
    const meta = await this.getBlobMeta(table, key);
    if (!meta) return;

    if (
      !Number.isSafeInteger(meta.totalChunks) ||
      meta.totalChunks < 0 ||
      meta.totalChunks > MAX_CHUNKS_SAFETY_CAP
    ) {
      return;
    }

    if (meta.size === 0) {
      if (meta.totalChunks > 1) {
        throw new KvdbError(
          "QUERY",
          `Corrupted blob "${key}": expected 0 bytes with ${meta.totalChunks} chunks`,
        );
      }
      if (meta.checksum !== undefined) {
        const actual = createHash("sha256").update(Buffer.alloc(0)).digest("hex");
        if (actual !== meta.checksum) {
          throw new KvdbSerializationError(
            `Blob "${key}" checksum mismatch: expected ${meta.checksum}, got ${actual}`,
          );
        }
      }
      return;
    }

    const BATCH = MAX_UPLOAD_CONCURRENCY;
    const fetchBatch = (start: number): Promise<unknown[]> => {
      const count = Math.min(BATCH, meta.totalChunks - start);
      const keys = Array.from({ length: count }, (_, offset) =>
        chunkKey(key, start + offset, meta.version),
      );
      return table.getMany(keys, { skipCache: true });
    };

    const hasher = meta.checksum !== undefined ? createHash("sha256") : undefined;
    let totalRead = 0;
    let currentPromise: Promise<unknown[]> | undefined = fetchBatch(0);
    let nextPromise: Promise<unknown[]> | undefined;
    try {
      for (let start = 0; start < meta.totalChunks; start += BATCH) {
        const nextStart = start + BATCH;
        nextPromise = nextStart < meta.totalChunks ? fetchBatch(nextStart) : undefined;
        // Attach no-op handler so early break/throw never causes an unhandled rejection on prefetched batch
        nextPromise?.catch(() => {});

        const chunks = await currentPromise!;
        currentPromise = undefined;
        for (const raw of chunks) {
          if (typeof raw !== "string") {
            throw new KvdbError("QUERY", `Missing or expired blob chunk for key "${key}"`);
          }
          const buf = Buffer.from(raw, "base64");
          if (totalRead + buf.length > meta.size) {
            throw new KvdbError(
              "QUERY",
              `Corrupted blob "${key}": size exceeds manifest (${meta.size} bytes)`,
            );
          }
          hasher?.update(buf);
          totalRead += buf.length;
          yield buf;
        }
        currentPromise = nextPromise;
        nextPromise = undefined;
      }
    } finally {
      currentPromise?.catch(() => {});
      nextPromise?.catch(() => {});
    }

    if (totalRead !== meta.size) {
      throw new KvdbError(
        "QUERY",
        `Corrupted blob "${key}": expected ${meta.size} bytes, got ${totalRead}`,
      );
    }

    if (hasher) {
      const actual = hasher.digest("hex");
      if (actual !== meta.checksum) {
        throw new KvdbSerializationError(
          `Blob "${key}" checksum mismatch: expected ${meta.checksum}, got ${actual}`,
        );
      }
    }
  }

  /**
   * Read the metadata manifest of a blob.
   */
  static async getBlobMeta<V, C extends Record<string, unknown>>(
    table: Table<V, C>,
    key: string,
  ): Promise<BlobMeta | undefined> {
    assertBlobSupported(table);
    validateBlobKey(key);
    return (await table.get(`_blob:${key}:meta`)) as unknown as BlobMeta | undefined;
  }

  /**
   * Delete a blob, including all its chunk slices and metadata manifest.
   */
  static async deleteBlob<V, C extends Record<string, unknown>>(
    table: Table<V, C>,
    key: string,
  ): Promise<boolean> {
    assertBlobSupported(table);
    validateBlobKey(key);
    const metaKey = `_blob:${key}:meta`;
    const meta = await this.getBlobMeta(table, key);
    if (!meta) return false;

    const validCount = validChunkCount(meta.totalChunks);
    const chunkKeys = buildChunkKeys(key, validCount, meta.version);

    if (chunkKeys.length > 0) {
      await table.deleteMany(chunkKeys);
    }

    // Re-verify version before deleting metadata so a concurrent putBlob() overwrite is not wiped
    const latestMeta = await this.getBlobMeta(table, key);
    if (
      latestMeta &&
      latestMeta.version === meta.version &&
      (meta.version !== undefined || latestMeta.createdAt === meta.createdAt)
    ) {
      await table.delete(metaKey);
      return true;
    }

    return false;
  }

  /**
   * Safely remove orphaned `_blob:*:chunk:*` records whose parent `_blob:*:meta`
   * no longer exists or references a different `version`.
   *
   * Chunks whose version timestamp is newer than `graceMs` (default 5 minutes)
   * are always skipped so in-flight uploads are never touched. Legacy chunks
   * without an embedded timestamp are only removed when `graceMs === 0` or when
   * a newer parent metadata record has existed for at least `graceMs`.
   */
  static async gcOrphans<V, C extends Record<string, unknown>>(
    table: Table<V, C>,
    options: { graceMs?: number } = {},
  ): Promise<number> {
    assertBlobSupported(table);
    const graceMs = options.graceMs !== undefined ? options.graceMs : DEFAULT_GC_GRACE_MS;
    if (typeof graceMs !== "number" || !Number.isFinite(graceMs) || graceMs < 0) {
      throw new KvdbError("CONFIG", `graceMs must be a non-negative finite number, got ${graceMs}`);
    }

    const now = Date.now();
    const candidatesByBlob = new Map<string, Array<{ fullKey: string; version?: string; hasTimestamp: boolean }>>();

    for await (const fullKey of table.keys("_blob:")) {
      let blobKey: string | undefined;
      let version: string | undefined;
      const versionedMatch = VERSIONED_CHUNK_RE.exec(fullKey);
      if (versionedMatch) {
        blobKey = versionedMatch[1];
        version = versionedMatch[2];
      } else {
        const legacyMatch = LEGACY_CHUNK_RE.exec(fullKey);
        if (legacyMatch) {
          blobKey = legacyMatch[1];
          version = undefined;
        }
      }
      if (!blobKey) continue;

      const chunkTs = parseVersionTimestamp(version);
      if (chunkTs !== undefined && now - chunkTs < graceMs) {
        // Recent upload — skip immediately so in-flight uploads are never touched.
        continue;
      }

      let list = candidatesByBlob.get(blobKey);
      if (!list) {
        list = [];
        candidatesByBlob.set(blobKey, list);
      }
      list.push({ fullKey, version, hasTimestamp: chunkTs !== undefined });
    }

    if (candidatesByBlob.size === 0) return 0;

    const blobKeys = Array.from(candidatesByBlob.keys());
    const orphanKeys: string[] = [];

    for (let i = 0; i < blobKeys.length; i += GC_BATCH_SIZE) {
      const batchBlobKeys = blobKeys.slice(i, i + GC_BATCH_SIZE);
      const metaKeys = batchBlobKeys.map((k) => `_blob:${k}:meta`);
      const metas = (await table.getMany(metaKeys, { skipCache: true })) as unknown as Array<
        BlobMeta | undefined
      >;

      for (let j = 0; j < batchBlobKeys.length; j++) {
        const blobKey = batchBlobKeys[j]!;
        const meta = metas[j];
        const chunks = candidatesByBlob.get(blobKey);
        if (!chunks) continue;

        for (const chunk of chunks) {
          if (meta && meta.version === chunk.version) {
            continue;
          }
          if (!chunk.hasTimestamp && graceMs > 0) {
            // Without an embedded chunk timestamp, only reclaim once a replacing meta
            // has been committed for at least graceMs to protect legacy in-flight uploads.
            if (!meta || now - meta.createdAt < graceMs) {
              continue;
            }
          }
          orphanKeys.push(chunk.fullKey);
        }
      }
    }

    let deleted = 0;
    for (let i = 0; i < orphanKeys.length; i += GC_BATCH_SIZE) {
      const batch = orphanKeys.slice(i, i + GC_BATCH_SIZE);
      deleted += await table.deleteMany(batch);
    }

    return deleted;
  }

  private static async cleanupReplacedVersion<V, C extends Record<string, unknown>>(
    table: Table<V, C>,
    key: string,
    previousMeta: BlobMeta | undefined,
    currentVersion: string,
  ): Promise<void> {
    if (previousMeta && previousMeta.version !== currentVersion) {
      const oldCount = validChunkCount(previousMeta.totalChunks);
      if (oldCount > 0) {
        const oldKeys = buildChunkKeys(key, oldCount, previousMeta.version);
        await table.deleteMany(oldKeys).catch(() => {});
      }
    }
  }
}
