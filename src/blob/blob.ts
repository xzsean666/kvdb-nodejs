// Chunked Blob Storage implementation (docs/SPEC.md §26)
import { randomUUID } from "node:crypto";
import type { Table } from "../core/table.js";
import type { BlobMeta, BlobOptions } from "./types.js";
import { KvdbError } from "../core/errors.js";

const DEFAULT_CHUNK_SIZE = 256 * 1024; // 256 KB
const DEFAULT_MAX_BLOB_SIZE = 100 * 1024 * 1024; // 100 MB
const MAX_UPLOAD_CONCURRENCY = 4;
const MAX_CHUNKS_SAFETY_CAP = 100_000;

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
    (typeof options.ttlMs !== "number" || Number.isNaN(options.ttlMs) || options.ttlMs <= 0)
  ) {
    throw new KvdbError("CONFIG", `ttlMs must be a positive number, got ${options.ttlMs}`);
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
    const version = randomUUID();
    const now = Date.now();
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
          const currentMeta = await this.getBlobMeta(table, key).catch(() => undefined);
          safeToCleanup = currentMeta?.version !== version;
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
    const version = randomUUID();
    const now = Date.now();
    const expiresAt =
      options.ttlMs !== undefined && Number.isFinite(options.ttlMs)
        ? now + options.ttlMs
        : undefined;

    const writtenChunkKeys: string[] = [];
    const inFlight = new Set<Promise<void>>();
    const allTasks: Promise<void>[] = [];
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
      allTasks.push(task);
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

      await Promise.allSettled(allTasks);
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
      };
      metaWriteAttempted = true;
      await table.set(`_blob:${key}:meta`, meta as unknown as V, {
        ttlMs: computeRemainingTtl(expiresAt) ?? options.ttlMs,
      });
      await this.cleanupReplacedVersion(table, key, previousMeta, version);
      return meta;
    } catch (err) {
      await Promise.allSettled(allTasks);
      if (writtenChunkKeys.length > 0) {
        let safeToCleanup = !metaWriteAttempted;
        if (metaWriteAttempted) {
          const currentMeta = await this.getBlobMeta(table, key).catch(() => undefined);
          safeToCleanup = currentMeta?.version !== version;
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
      return meta.totalChunks <= 1 ? Buffer.alloc(0) : undefined;
    }

    const chunkKeys = buildChunkKeys(key, meta.totalChunks, meta.version);
    const chunks = await table.getMany(chunkKeys, { skipCache: true });

    const output = Buffer.allocUnsafe(meta.size);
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
      offset += written;
      chunks[i] = undefined;
    }

    if (offset !== meta.size) {
      throw new KvdbError(
        "QUERY",
        `Corrupted blob "${key}": expected ${meta.size} bytes, got ${offset}`,
      );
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
  }

  /**
   * Read the metadata manifest of a blob.
   */
  static async getBlobMeta<V, C extends Record<string, unknown>>(
    table: Table<V, C>,
    key: string,
  ): Promise<BlobMeta | undefined> {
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
    }

    return true;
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
