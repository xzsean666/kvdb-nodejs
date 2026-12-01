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

function assertBlobSupported(table: Table<any>): void {
  if (table.softDeleteEnabled) {
    throw new KvdbError(
      "CONFIG",
      "BlobStorage is not supported on tables with softDelete enabled",
    );
  }
}

export class BlobStorage {
  /**
   * Slice and write a large data payload into chunked storage with versioned chunks
   * so overwrites never tear concurrent reads and orphaned chunks are cleaned up.
   */
  static async putBlob(
    table: Table<any>,
    key: string,
    data: Buffer | Uint8Array | string,
    options: BlobOptions = {},
  ): Promise<BlobMeta> {
    assertBlobSupported(table);

    const buffer = typeof data === "string"
      ? Buffer.from(data, "utf8")
      : Buffer.isBuffer(data)
        ? data
        : Buffer.from(data.buffer, data.byteOffset, data.byteLength);

    const maxBlobSize =
      options.maxBlobSize !== undefined ? options.maxBlobSize : DEFAULT_MAX_BLOB_SIZE;
    if (Number.isNaN(maxBlobSize) || maxBlobSize < 0) {
      throw new KvdbError("CONFIG", `Invalid maxBlobSize: ${maxBlobSize}`);
    }
    if (maxBlobSize > 0 && Number.isFinite(maxBlobSize) && buffer.length > maxBlobSize) {
      throw new KvdbError(
        "CONFIG",
        `Blob size ${buffer.length} bytes exceeds maximum allowed limit of ${maxBlobSize} bytes`,
      );
    }

    const chunkSize = options.chunkSize !== undefined ? options.chunkSize : DEFAULT_CHUNK_SIZE;
    if (!Number.isSafeInteger(chunkSize) || chunkSize <= 0) {
      throw new KvdbError("CONFIG", `chunkSize must be a positive safe integer, got ${chunkSize}`);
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

    const meta: BlobMeta = {
      key,
      size: buffer.length,
      chunkSize,
      totalChunks,
      contentType: options.contentType,
      createdAt: now,
      version,
    };

    const ttlMs = options.ttlMs;
    const writtenChunkKeys: string[] = [];

    try {
      // Upload chunks with bounded concurrency to avoid flooding connections/memory
      let nextChunkIndex = 0;
      const workerCount = Math.min(MAX_UPLOAD_CONCURRENCY, totalChunks);
      const workers = Array.from({ length: workerCount }, async () => {
        while (true) {
          const i = nextChunkIndex++;
          if (i >= totalChunks) break;
          const start = i * chunkSize;
          const end = Math.min(start + chunkSize, buffer.length);
          const slice = buffer.subarray(start, end);
          const cKey = chunkKey(key, i, version);
          writtenChunkKeys.push(cKey);
          await table.set(cKey, slice.toString("base64"), { ttlMs });
        }
      });
      await Promise.all(workers);

      await table.set(`_blob:${key}:meta`, meta, { ttlMs });
    } catch (err) {
      // Clean up newly written partial chunks on failure so orphans aren't leaked
      if (writtenChunkKeys.length > 0) {
        await table.deleteMany(writtenChunkKeys).catch(() => {});
      }
      throw err;
    }

    // Best-effort cleanup of replaced version chunks after new manifest is live
    if (
      previousMeta &&
      Number.isSafeInteger(previousMeta.totalChunks) &&
      previousMeta.totalChunks > 0 &&
      previousMeta.totalChunks <= MAX_CHUNKS_SAFETY_CAP
    ) {
      const oldKeys = buildChunkKeys(key, previousMeta.totalChunks, previousMeta.version);
      await table.deleteMany(oldKeys).catch(() => {});
    }

    return meta;
  }

  /**
   * Retrieve and reassemble all chunks into a complete Buffer.
   */
  static async getBlob(
    table: Table<any>,
    key: string,
  ): Promise<Buffer | undefined> {
    assertBlobSupported(table);
    const meta = await this.getBlobMeta(table, key);
    if (!meta) return undefined;

    if (
      !Number.isSafeInteger(meta.totalChunks) ||
      meta.totalChunks < 0 ||
      meta.totalChunks > MAX_CHUNKS_SAFETY_CAP
    ) {
      return undefined;
    }

    if (meta.size === 0) {
      return Buffer.alloc(0);
    }

    const chunkKeys = buildChunkKeys(key, meta.totalChunks, meta.version);
    const chunks = await table.getMany(chunkKeys);
    const buffers: Buffer[] = [];

    for (let i = 0; i < chunks.length; i++) {
      const chunkRaw = chunks[i];
      if (typeof chunkRaw !== "string") {
        // Missing chunk: partial corruption or expired
        return undefined;
      }
      buffers.push(Buffer.from(chunkRaw, "base64"));
    }

    const assembled = Buffer.concat(buffers);
    return assembled.length === meta.size ? assembled : undefined;
  }

  /**
   * Read the metadata manifest of a blob.
   */
  static async getBlobMeta(
    table: Table<any>,
    key: string,
  ): Promise<BlobMeta | undefined> {
    return (await table.get(`_blob:${key}:meta`)) as BlobMeta | undefined;
  }

  /**
   * Delete a blob, including all its chunk slices and metadata manifest.
   */
  static async deleteBlob(
    table: Table<any>,
    key: string,
  ): Promise<boolean> {
    assertBlobSupported(table);
    const meta = await this.getBlobMeta(table, key);
    if (!meta) return false;

    const validCount =
      Number.isSafeInteger(meta.totalChunks) &&
      meta.totalChunks > 0 &&
      meta.totalChunks <= MAX_CHUNKS_SAFETY_CAP
        ? meta.totalChunks
        : 0;
    const chunkKeys = buildChunkKeys(key, validCount, meta.version);

    await Promise.all([
      chunkKeys.length > 0 ? table.deleteMany(chunkKeys) : Promise.resolve(0),
      table.delete(`_blob:${key}:meta`),
    ]);

    return true;
  }
}
