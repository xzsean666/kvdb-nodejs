// Table high-level DX & batch primitives extracted from Table to keep `table.ts` cohesive.

import { performance } from "node:perf_hooks";
import type { Driver, SchemaTableDriver } from "../drivers/types.js";
import type { HookRuntime } from "../plugins/runtime.js";
import type { KeyScope } from "./key.js";
import { toPhysicalPrefix, toUserKey } from "./key.js";
import { KvdbError, KvdbQueryError } from "./errors.js";
import { deserialize } from "./serializer.js";
import { isSoftDeletedValue } from "./soft-delete.js";
import { parsePath } from "../query/parser.js";
import type { FindQuery } from "./table-query.js";
import type { UpdateOptions, UpdatePatch } from "./table-mutations.js";

export interface PaginateQuery extends FindQuery {
  page?: number;
  pageSize?: number;
}

export interface PaginatedResult<Value> {
  items: Array<{ key: string; value: Value }>;
  total: number;
  page: number;
  pageSize: number;
  totalPages: number;
  hasNext: boolean;
  hasPrev: boolean;
}

export interface TableDxHost<Value, Columns extends Record<string, unknown>> {
  scope: KeyScope;
  hooks: HookRuntime;
  softDeleteEnabled: boolean;
  isMissingUpdateTarget: (err: unknown) => boolean;
  flushPendingBatchIfAny: () => Promise<void>;
  getDriver: () => Promise<Driver>;
  schemaDriver: () => Promise<SchemaTableDriver | undefined>;
  applyAfterReadValue: (key: string, value: Value | undefined) => Promise<Value | undefined>;
  find: (query?: FindQuery) => Promise<Array<{ key: string; value: Value }>>;
  findCursor: (query?: FindQuery) => AsyncGenerator<{ key: string; value: Value }, void, unknown>;
  count: (query?: FindQuery) => Promise<number>;
  update: (
    key: string | number,
    patch: UpdatePatch<Value>,
    options?: UpdateOptions<Columns, Value>,
  ) => Promise<Value>;
  deleteMany: (keys: (string | number)[]) => Promise<number>;
  hardDelete: (key: string | number) => Promise<boolean>;
  recordMetric: (
    kind: "read" | "write" | "delete",
    startMs: number,
    success: boolean,
    key?: string,
    op?: string,
  ) => void;
}

const UPDATE_WHERE_MISSING = Symbol("kvdb.table.updateWhereMissing");
const DEFAULT_BATCH_MUTATION_CONCURRENCY = 32;

async function runWithConcurrency<T, R>(
  items: readonly T[],
  concurrency: number,
  fn: (item: T) => Promise<R>,
): Promise<R[]> {
  if (items.length === 0) return [];
  const results: R[] = new Array(items.length);
  let nextIdx = 0;
  const workers = Array.from({ length: Math.min(Math.max(1, concurrency), items.length) }, async () => {
    while (true) {
      const idx = nextIdx++;
      if (idx >= items.length) break;
      results[idx] = await fn(items[idx]!);
    }
  });
  await Promise.all(workers);
  return results;
}

export async function runUpdateMany<Value, Columns extends Record<string, unknown>>(
  host: TableDxHost<Value, Columns>,
  updates: Array<{
    key: string | number;
    patch: UpdatePatch<Value>;
    options?: UpdateOptions<Columns, Value>;
  }>,
  options: { concurrency?: number } = {},
): Promise<Value[]> {
  if (updates.length === 0) return [];
  const rawConc =
    options.concurrency !== undefined && Number.isFinite(options.concurrency)
      ? Math.floor(options.concurrency)
      : 8;
  const concurrency = Math.max(1, Math.min(DEFAULT_BATCH_MUTATION_CONCURRENCY, rawConc));
  return runWithConcurrency(updates, concurrency, (item) =>
    host.update(item.key, item.patch, item.options),
  );
}

export async function runUpdateWhere<Value, Columns extends Record<string, unknown>>(
  host: TableDxHost<Value, Columns>,
  where: Record<string, unknown>,
  mutator: (current: Value, key: string) => Value,
  options: {
    limit?: number;
    batchSize?: number;
    keys?: Record<string, unknown>;
    includeDeleted?: boolean;
  } = {},
): Promise<number> {
  const start = performance.now();
  const rawBatch =
    options.batchSize !== undefined && Number.isFinite(options.batchSize)
      ? Math.floor(options.batchSize)
      : 100;
  const batchSize = Math.max(1, Math.min(500, rawBatch));
  const minimalSelect = !host.hooks.has("afterRead")
    ? host.softDeleteEnabled
      ? ["_deletedAt"]
      : ["_id"]
    : undefined;

  const flushBatch = async (slice: string[]): Promise<number> => {
    const updateOpts = options.includeDeleted ? { includeDeleted: true } : undefined;
    const outcomes = await runWithConcurrency(
      slice,
      DEFAULT_BATCH_MUTATION_CONCURRENCY,
      async (k) => {
        try {
          await host.update(
            k,
            (curr) => {
              if (curr === undefined) {
                throw UPDATE_WHERE_MISSING;
              }
              return mutator(curr, k);
            },
            updateOpts,
          );
          return 1;
        } catch (err) {
          if (err === UPDATE_WHERE_MISSING || host.isMissingUpdateTarget(err)) {
            return 0;
          }
          throw err;
        }
      },
    );
    let n = 0;
    for (const item of outcomes) n += item;
    return n;
  };

  let updatedCount = 0;
  let buffer: string[] = [];
  for await (const entry of host.findCursor({
    where,
    keys: options.keys,
    limit: options.limit,
    includeDeleted: options.includeDeleted,
    select: minimalSelect,
  })) {
    buffer.push(entry.key);
    if (buffer.length >= batchSize) {
      const batch = buffer;
      buffer = [];
      updatedCount += await flushBatch(batch);
    }
  }
  if (buffer.length > 0) {
    updatedCount += await flushBatch(buffer);
  }

  host.recordMetric("write", start, updatedCount > 0, undefined, "updateWhere");
  return updatedCount;
}

export async function runDeleteWhere<Value, Columns extends Record<string, unknown>>(
  host: TableDxHost<Value, Columns>,
  where: Record<string, unknown>,
  options: {
    limit?: number;
    batchSize?: number;
    keys?: Record<string, unknown>;
    hard?: boolean;
  } = {},
): Promise<number> {
  const start = performance.now();
  const rawBatch =
    options.batchSize !== undefined && Number.isFinite(options.batchSize)
      ? Math.floor(options.batchSize)
      : 200;
  const batchSize = Math.max(1, Math.min(500, rawBatch));
  const minimalSelect = !host.hooks.has("afterRead")
    ? host.softDeleteEnabled
      ? ["_deletedAt"]
      : ["_id"]
    : undefined;

  const flushBatch = async (batch: string[]): Promise<number> => {
    if (options.hard && host.softDeleteEnabled) {
      const counts = await runWithConcurrency(
        batch,
        DEFAULT_BATCH_MUTATION_CONCURRENCY,
        (k) => host.hardDelete(k),
      );
      let n = 0;
      for (const ok of counts) if (ok) n++;
      return n;
    }
    return host.deleteMany(batch);
  };

  let deletedTotal = 0;
  let buffer: string[] = [];
  for await (const entry of host.findCursor({
    where,
    keys: options.keys,
    limit: options.limit,
    includeDeleted: Boolean(options.hard),
    select: minimalSelect,
  })) {
    buffer.push(entry.key);
    if (buffer.length >= batchSize) {
      const batch = buffer;
      buffer = [];
      deletedTotal += await flushBatch(batch);
    }
  }
  if (buffer.length > 0) {
    deletedTotal += await flushBatch(buffer);
  }

  host.recordMetric("delete", start, deletedTotal > 0, undefined, "deleteWhere");
  return deletedTotal;
}

export async function runPaginate<Value, Columns extends Record<string, unknown>>(
  host: TableDxHost<Value, Columns>,
  query: PaginateQuery = {},
): Promise<PaginatedResult<Value>> {
  const page = query.page ?? 1;
  const pageSize = query.pageSize ?? 20;
  if (!Number.isSafeInteger(page) || page < 1) {
    throw new KvdbError("CONFIG", `paginate page must be an integer >= 1, got ${page}`, {
      detailCode: "VALIDATION",
    });
  }
  if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1000) {
    throw new KvdbError("CONFIG", `paginate pageSize must be between 1 and 1000, got ${pageSize}`, {
      detailCode: "VALIDATION",
    });
  }

  const { page: _p, pageSize: _ps, limit: _l, offset: _o, ...baseQuery } = query;
  const [total, items] = await Promise.all([
    host.count({
      where: baseQuery.where,
      keys: baseQuery.keys,
      includeDeleted: baseQuery.includeDeleted,
    }),
    host.find({
      ...baseQuery,
      limit: pageSize,
      offset: (page - 1) * pageSize,
    }),
  ]);

  const totalPages = total === 0 ? 0 : Math.ceil(total / pageSize);
  return {
    items,
    total,
    page,
    pageSize,
    totalPages,
    hasNext: page < totalPages,
    hasPrev: page > 1,
  };
}

export async function* runScan<Value, Columns extends Record<string, unknown>>(
  host: TableDxHost<Value, Columns>,
  prefix?: string,
  options: { includeDeleted?: boolean; select?: string[] } = {},
): AsyncGenerator<{ key: string; value: Value }, void, unknown> {
  await host.flushPendingBatchIfAny();
  const schema = await host.schemaDriver();
  const hasAfterRead = host.hooks.has("afterRead");
  if (schema) {
    const iter = host.findCursor({
      includeDeleted: options.includeDeleted,
      select: options.select,
    });
    for await (const row of iter) {
      if (prefix && !row.key.startsWith(prefix)) continue;
      yield row;
    }
    return;
  }

  const driver = await host.getDriver();
  if (!driver.iterator) {
    for await (const row of host.findCursor({
      includeDeleted: options.includeDeleted,
      select: options.select,
    })) {
      if (prefix && !row.key.startsWith(prefix)) continue;
      yield row;
    }
    return;
  }

  const physPrefix = toPhysicalPrefix(host.scope, prefix ?? "");
  const now = Date.now();
  for await (const [physKey, entry] of driver.iterator(physPrefix)) {
    if (entry.expiresAt !== undefined && entry.expiresAt <= now) continue;
    const userKey = toUserKey(host.scope, physKey);
    if (userKey.startsWith("_qce:") || userKey.startsWith("__kvdb_")) continue;
    const parsed = deserialize<Value>(entry.value);
    if (host.softDeleteEnabled && !options.includeDeleted && isSoftDeletedValue(parsed)) continue;
    const finalVal = hasAfterRead
      ? ((await host.applyAfterReadValue(userKey, parsed)) as Value)
      : parsed;
    yield { key: userKey, value: finalVal };
  }
}

export async function* runKeys<Value, Columns extends Record<string, unknown>>(
  host: TableDxHost<Value, Columns>,
  prefix?: string,
  options: { includeDeleted?: boolean } = {},
): AsyncGenerator<string, void, unknown> {
  await host.flushPendingBatchIfAny();
  const schema = await host.schemaDriver();
  if (!schema && !host.softDeleteEnabled) {
    const driver = await host.getDriver();
    if (driver.iterator) {
      const physPrefix = toPhysicalPrefix(host.scope, prefix ?? "");
      const now = Date.now();
      for await (const [physKey, entry] of driver.iterator(physPrefix)) {
        if (entry.expiresAt !== undefined && entry.expiresAt <= now) continue;
        const userKey = toUserKey(host.scope, physKey);
        if (userKey.startsWith("_qce:") || userKey.startsWith("__kvdb_")) continue;
        yield userKey;
      }
      return;
    }
  }
  const minimalSelect =
    schema && !host.hooks.has("afterRead")
      ? host.softDeleteEnabled
        ? ["_deletedAt"]
        : ["_id"]
      : undefined;
  for await (const entry of runScan(host, prefix, {
    includeDeleted: options.includeDeleted,
    select: minimalSelect,
  })) {
    yield entry.key;
  }
}

export async function runIncrement<Value, Columns extends Record<string, unknown>>(
  host: TableDxHost<Value, Columns>,
  key: string | number,
  amount: number = 1,
  options: { path?: string; ttlMs?: number; default?: number } = {},
): Promise<number> {
  if (typeof amount !== "number" || !Number.isFinite(amount)) {
    throw new KvdbError("QUERY", "Increment amount must be a finite number");
  }
  const initial = options.default ?? 0;
  let finalValue = 0;

  let pathSegments: string[] | undefined;
  if (options.path) {
    pathSegments = parsePath(options.path).segments.map((seg) => {
      const segKey = "index" in seg ? String(seg.index) : seg.key;
      if (segKey === "__proto__" || segKey === "constructor" || segKey === "prototype") {
        throw new KvdbError(
          "CONFIG",
          `Invalid path segment "${segKey}": prototype pollution prevention`,
        );
      }
      return segKey;
    });
  }

  const toNum = (raw: unknown): number => {
    if (typeof raw === "number") return Number.isFinite(raw) ? raw : initial;
    if (typeof raw === "string" && raw.trim() !== "") {
      const n = Number(raw);
      return Number.isFinite(n) ? n : initial;
    }
    return initial;
  };

  await host.update(
    key,
    (curr: Value) => {
      if (pathSegments && pathSegments.length > 0) {
        const obj: Record<string, unknown> =
          curr && typeof curr === "object" && !Array.isArray(curr)
            ? { ...(curr as Record<string, unknown>) }
            : {};
        let target: Record<string, unknown> = obj;
        for (let i = 0; i < pathSegments.length - 1; i++) {
          const seg = pathSegments[i]!;
          if (Array.isArray(target) && !/^(?:0|[1-9]\d*)$/.test(seg)) {
            throw new KvdbQueryError(
              `Cannot traverse non-index property "${seg}" on an array at path "${options.path}"`,
            );
          }
          const existing = target[seg];
          const next: Record<string, unknown> =
            !existing || typeof existing !== "object"
              ? {}
              : Array.isArray(existing)
                ? ([...existing] as unknown as Record<string, unknown>)
                : { ...(existing as Record<string, unknown>) };
          target[seg] = next;
          target = next;
        }
        const lastSeg = pathSegments[pathSegments.length - 1]!;
        if (Array.isArray(target) && !/^(?:0|[1-9]\d*)$/.test(lastSeg)) {
          throw new KvdbQueryError(
            `Cannot increment non-index property "${lastSeg}" on an array at path "${options.path}"`,
          );
        }
        finalValue = toNum(target[lastSeg]) + amount;
        target[lastSeg] = finalValue;
        return obj as Value;
      }
      finalValue = (curr === undefined ? initial : toNum(curr)) + amount;
      return finalValue as unknown as Value;
    },
    { upsert: true, ttlMs: options.ttlMs, default: (options.path ? {} : initial) as unknown as Value },
  );

  return finalValue;
}
