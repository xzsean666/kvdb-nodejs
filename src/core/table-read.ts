// Table read, query, streaming, and diagnostic helpers extracted from `table.ts`.
// No imports from `table.ts` or `table-write.ts` — all dependencies flow through `TableReadHost`.

import { performance } from "node:perf_hooks";
import type { Driver, SchemaTableDriver } from "../drivers/types.js";
import type { Cache } from "../cache/cache.js";
import type { HookRuntime } from "../plugins/runtime.js";
import type { AutoIndexManager } from "./auto-index.js";
import type { KeyScope } from "./key.js";
import { namespacePrefix, toPhysicalKey, toPhysicalPrefix, toUserKey } from "./key.js";
import { KvdbError } from "./errors.js";
import { deserialize } from "./serializer.js";
import { isSoftDeletedValue } from "./soft-delete.js";
import type { FieldPath, QueryNode, SortSpec } from "../query/ast.js";
import { parseSelectPaths, projectValue } from "../query/projection.js";
import { collectFieldPaths } from "../query/paths.js";
import type { WriteBatcher } from "./batcher.js";
import type { TableCacheCoordinator } from "./table-cache.js";
import type { MetricsCollector } from "../metrics/metrics.js";
import type { PhysicalRecord } from "./table-schema.js";
import { buildExplainResult, prepareKvQuery, prepareSchemaQuery } from "./table-query.js";
import type { FindQuery, QueryExplainResult } from "./table-query.js";
import { assertPrimitiveKey, ttlFromExpiry } from "./table-mutations.js";
import { readBatchOverlay } from "./table-batch.js";

const SOFT_DELETED_AT_PATH: FieldPath = {
  source: "_deletedAt",
  segments: [{ key: "_deletedAt" }],
  sourceKind: "value",
};
const NOT_SOFT_DELETED_NODE: QueryNode = {
  kind: "or",
  children: [
    { kind: "exists", path: SOFT_DELETED_AT_PATH, value: false },
    { kind: "cmp", op: "$eq", path: SOFT_DELETED_AT_PATH, value: null },
  ],
};

function withNotSoftDeleted(whereNode: QueryNode): QueryNode {
  if (whereNode.kind === "true") return NOT_SOFT_DELETED_NODE;
  return { kind: "and", children: [whereNode, NOT_SOFT_DELETED_NODE] };
}

function recordAutoIndexPaths<Value>(
  host: TableReadHost<Value>,
  driver: Driver,
  where: QueryNode,
  sort?: SortSpec[],
): void {
  if (!host.autoIndex || driver.capabilities.jsonQuery === "none") return;
  const paths = collectFieldPaths(where, sort);
  const scopedPaths = paths.map((path) => `${host.namespace}::${path}`);
  const toIndex = host.autoIndex.record(scopedPaths);
  if (toIndex.length > 0) {
    void Promise.all(
      toIndex.map((scopedPath) => {
        const path = scopedPath.slice(host.namespace.length + 2);
        return Promise.resolve(driver.ensureIndex(path)).catch(() => {
          host.autoIndex?.release(scopedPath);
        });
      }),
    );
  }
}

export interface TableReadHost<Value> {
  scope: KeyScope;
  namespace: string;
  schemaName?: string;
  cache?: Cache;
  cacheCoord: TableCacheCoordinator<Value>;
  hooks: HookRuntime;
  autoIndex?: AutoIndexManager;
  metrics?: MetricsCollector;
  writeBatcher?: WriteBatcher<Value>;
  softDeleteEnabled: boolean;
  isInTransaction: () => boolean;
  getDriver: () => Promise<Driver>;
  schemaDriver: () => Promise<SchemaTableDriver | undefined>;
  cacheKey: (key: string, isSchema: boolean) => string;
  mutationToken: (strKey: string) => string;
  hasActiveUpdate: (strKey: string) => boolean;
  hasAnyActiveUpdate: () => boolean;
  awaitActiveUpdatesForKeys: (keys: readonly (string | number)[]) => Promise<void>;
  awaitAllActiveUpdates: () => Promise<void>;
  flushPendingBatchIfAny: () => Promise<void>;
  applyAfterReadValue: (key: string, value: Value | undefined) => Promise<Value | undefined>;
  applyAfterReadRows: <T extends { key: string | number; value: Value }>(rows: T[]) => Promise<T[]>;
}

export async function runGet<Value>(
  host: TableReadHost<Value>,
  key: string | number,
  options: { includeDeleted?: boolean; skipCache?: boolean } = {},
): Promise<Value | undefined> {
  assertPrimitiveKey(key);
  const start = performance.now();
  const strKey = String(key);
  if (host.hasActiveUpdate(strKey)) await host.awaitActiveUpdatesForKeys([key]);
  if (host.hooks.has("beforeRead")) {
    await host.hooks.run("beforeRead", {
      namespace: host.namespace,
      key: strKey,
      value: undefined,
    });
  }

  const inTx = host.isInTransaction();
  const overlay = readBatchOverlay(host.writeBatcher, inTx, key);
  let value = overlay.value;

  if (!overlay.handled) {
    const schema = await host.schemaDriver();
    const cKey = host.cacheKey(strKey, Boolean(schema));
    const useCache = Boolean(host.cache && !options.skipCache && !inTx);
    const cached = useCache ? await host.cache!.get<Value>(cKey) : undefined;
    if (cached !== undefined) {
      host.metrics?.recordCache(true);
      value = cached;
    } else {
      host.metrics?.recordCache(false);
      const mutToken = host.mutationToken(strKey);
      const rawEntry = schema
        ? await schema.getRecord(key)
        : await (await host.getDriver()).get(cKey);
      if (rawEntry !== undefined) {
        value = deserialize<Value>(rawEntry.value);
        if (useCache && host.mutationToken(strKey) === mutToken) {
          await host.cache!.set(cKey, value, ttlFromExpiry(rawEntry.expiresAt));
        }
      }
    }
  }

  if (host.softDeleteEnabled && !options.includeDeleted && isSoftDeletedValue(value)) {
    value = undefined;
  }

  const finalValue = await host.applyAfterReadValue(strKey, value);
  host.metrics?.recordRead(
    performance.now() - start,
    finalValue !== undefined,
    strKey,
    host.namespace,
    "get",
  );
  return finalValue;
}

export async function runExists<Value>(
  host: TableReadHost<Value>,
  key: string | number,
): Promise<boolean> {
  assertPrimitiveKey(key);
  const strKey = String(key);
  if (host.hasActiveUpdate(strKey)) await host.awaitActiveUpdatesForKeys([key]);
  if (host.softDeleteEnabled) {
    return (await runGet(host, key)) !== undefined;
  }
  const overlay = readBatchOverlay(host.writeBatcher, host.isInTransaction(), key);
  if (overlay.handled) return overlay.value !== undefined;
  const schema = await host.schemaDriver();
  if (schema) return (await schema.getRecord(key)) !== undefined;
  return (await host.getDriver()).has(toPhysicalKey(host.scope, strKey));
}

export async function runGetMany<Value>(
  host: TableReadHost<Value>,
  keys: (string | number)[],
  options: { skipCache?: boolean; includeDeleted?: boolean } = {},
): Promise<(Value | undefined)[]> {
  for (const k of keys) assertPrimitiveKey(k);
  if (keys.length === 0) return [];

  const start = performance.now();
  await host.awaitActiveUpdatesForKeys(keys);
  await host.flushPendingBatchIfAny();

  const strKeys = keys.map(String);
  if (host.hooks.has("beforeRead")) {
    for (const sk of strKeys) {
      await host.hooks.run("beforeRead", {
        namespace: host.namespace,
        key: sk,
        value: undefined,
      });
    }
  }

  const inTx = host.isInTransaction();
  const useCache = Boolean(host.cache && !options.skipCache && !inTx);
  const schema = await host.schemaDriver();
  if (schema && !schema.getRecords) {
    const results = await Promise.all(
      keys.map(async (k, idx) => {
        const sk = strKeys[idx]!;
        const cKey = host.cacheKey(sk, true);
        let val = useCache ? await host.cache!.get<Value>(cKey) : undefined;
        if (val !== undefined) {
          host.metrics?.recordCache(true);
        } else {
          host.metrics?.recordCache(false);
          const mutToken = host.mutationToken(sk);
          const rec = await schema.getRecord(k);
          if (rec !== undefined) {
            val = deserialize<Awaited<Value>>(rec.value);
            if (useCache && host.mutationToken(sk) === mutToken) {
              await host.cache!.set(cKey, val, ttlFromExpiry(rec.expiresAt));
            }
          }
        }
        if (host.softDeleteEnabled && !options.includeDeleted && isSoftDeletedValue(val)) {
          val = undefined;
        }
        return host.applyAfterReadValue(sk, val);
      }),
    );
    host.metrics?.recordRead(
      performance.now() - start,
      results.some((v) => v !== undefined),
      undefined,
      host.namespace,
      "getMany",
    );
    return results;
  }

  const isSchema = Boolean(schema);
  const driver = schema ? undefined : await host.getDriver();
  const cacheKeys = strKeys.map((sk) => host.cacheKey(sk, isSchema));
  const results: (Value | undefined)[] = new Array(keys.length);
  const missIndices: number[] = [];
  const missKeys: (string | number)[] = [];
  const missCacheKeys: string[] = [];

  if (useCache) {
    const cachedValues = await host.cache!.getMany<Value>(cacheKeys);
    for (let i = 0; i < cachedValues.length; i++) {
      if (cachedValues[i] !== undefined) {
        results[i] = cachedValues[i];
        host.metrics?.recordCache(true);
      } else {
        host.metrics?.recordCache(false);
        missIndices.push(i);
        missKeys.push(keys[i]!);
        missCacheKeys.push(cacheKeys[i]!);
      }
    }
  } else {
    for (let i = 0; i < keys.length; i++) {
      missIndices.push(i);
      missKeys.push(keys[i]!);
      missCacheKeys.push(cacheKeys[i]!);
    }
  }

  if (missKeys.length > 0) {
    const missStrKeys = missKeys.map(String);
    const mutTokens = missStrKeys.map((sk) => host.mutationToken(sk));
    const entries = schema
      ? await schema.getRecords!(missKeys)
      : driver!.getMany
        ? await driver!.getMany(missCacheKeys)
        : await Promise.all(missCacheKeys.map((ck) => driver!.get(ck)));

    const backfills: { key: string; value: Value; ttlMs?: number }[] = [];
    for (let m = 0; m < entries.length; m++) {
      const entry = entries[m];
      if (entry !== undefined) {
        const val = deserialize<Value>(entry.value);
        results[missIndices[m]!] = val;
        if (useCache && host.mutationToken(missStrKeys[m]!) === mutTokens[m]) {
          backfills.push({
            key: missCacheKeys[m]!,
            value: val,
            ttlMs: ttlFromExpiry(entry.expiresAt),
          });
        }
      }
    }
    if (backfills.length > 0) await host.cache!.setMany(backfills);
  }

  if (host.softDeleteEnabled && !options.includeDeleted) {
    for (let i = 0; i < results.length; i++) {
      if (isSoftDeletedValue(results[i])) results[i] = undefined;
    }
  }
  if (host.hooks.has("afterRead")) {
    for (let i = 0; i < results.length; i++) {
      results[i] = await host.applyAfterReadValue(strKeys[i]!, results[i]);
    }
  }

  host.metrics?.recordRead(
    performance.now() - start,
    results.some((v) => v !== undefined),
    undefined,
    host.namespace,
    "getMany",
  );
  return results;
}

export async function runGetByPrefix<Value>(
  host: TableReadHost<Value>,
  prefix: string,
): Promise<{ key: string; value: Value }[]> {
  await host.flushPendingBatchIfAny();
  if (await host.schemaDriver()) {
    throw new KvdbError(
      "UNSUPPORTED",
      "Prefix scan operations (getByPrefix) are not supported on physical schema tables; use find() instead.",
    );
  }
  const driver = await host.getDriver();
  const entries = await driver.getByPrefix(toPhysicalPrefix(host.scope, prefix));
  const mapped = entries.map((entry) => ({
    key: toUserKey(host.scope, entry.key),
    value: deserialize<Value>(entry.value),
  }));
  const live = host.softDeleteEnabled
    ? mapped.filter((item) => !isSoftDeletedValue(item.value))
    : mapped;
  return host.applyAfterReadRows(live);
}

export async function runExplain<Value>(
  host: TableReadHost<Value>,
  query: FindQuery = {},
): Promise<QueryExplainResult> {
  const driver = await host.getDriver();
  const schema = await host.schemaDriver();
  return buildExplainResult({
    driver,
    namespace: host.namespace,
    schemaName: host.schemaName,
    schema: schema?.schema,
    softDeleteEnabled: host.softDeleteEnabled,
    query,
    queryCacheEnabled: host.cacheCoord.queryCacheEnabled,
    cacheAvailable: Boolean(host.cache),
    inTransaction: host.isInTransaction(),
    pendingBatchCount: host.writeBatcher?.pendingCount ?? 0,
    isFlushingNow: host.writeBatcher?.isFlushingNow ?? false,
  });
}

export async function* streamRawEntries<Value, Columns extends Record<string, unknown>>(
  host: TableReadHost<Value>,
  query: FindQuery = {},
): AsyncGenerator<PhysicalRecord<Columns, Value>, void, unknown> {
  await host.flushPendingBatchIfAny();
  const selectPaths = parseSelectPaths(query.select);
  const filterSoftDeleted = host.softDeleteEnabled && !query.includeDeleted;
  const needsPostPagination =
    filterSoftDeleted && (query.limit !== undefined || query.offset !== undefined);
  const effectiveQuery = needsPostPagination
    ? {
        where: query.where,
        keys: query.keys,
        sort: query.sort,
        includeDeleted: query.includeDeleted,
        select: query.select,
        yieldEvery: query.yieldEvery,
      }
    : query;
  const offset = needsPostPagination ? (query.offset ?? 0) : 0;
  const limit = needsPostPagination ? query.limit : undefined;
  let skipped = 0;
  let yielded = 0;

  const schema = await host.schemaDriver();
  if (schema) {
    const { whereNode, findOpts } = await prepareSchemaQuery(
      effectiveQuery,
      schema.schema,
      host.softDeleteEnabled,
      host.namespace,
      host.hooks,
    );
    const iterable = schema.findCursor
      ? schema.findCursor(whereNode, findOpts)
      : await schema.find(whereNode, findOpts);
    for await (const row of iterable) {
      const val = deserialize<Value>(row.value);
      if (filterSoftDeleted && isSoftDeletedValue(val)) continue;
      if (needsPostPagination && skipped < offset) {
        skipped++;
        continue;
      }
      yield {
        key: row.key,
        keys: row.columns as Partial<Columns>,
        value: projectValue(val, selectPaths),
      };
      if (needsPostPagination) {
        yielded++;
        if (limit !== undefined && yielded >= limit) break;
      }
    }
    if (host.hooks.has("afterQuery")) {
      await host.hooks.run("afterQuery", {
        namespace: host.namespace,
        where: whereNode,
        options: findOpts,
      });
    }
    return;
  }

  const driver = await host.getDriver();
  const parsed = await prepareKvQuery(
    effectiveQuery,
    host.softDeleteEnabled,
    host.namespace,
    host.hooks,
  );
  const prefix = namespacePrefix(host.scope);
  const iterable = driver.findCursor
    ? driver.findCursor(parsed.where, parsed.options, prefix)
    : await driver.find(parsed.where, parsed.options, prefix);
  recordAutoIndexPaths(host, driver, parsed.where, parsed.options?.sort);
  for await (const entry of iterable) {
    const val = deserialize<Value>(entry.value);
    if (filterSoftDeleted && isSoftDeletedValue(val)) continue;
    if (needsPostPagination && skipped < offset) {
      skipped++;
      continue;
    }
    yield {
      key: toUserKey(host.scope, entry.key),
      keys: {} as Partial<Columns>,
      value: projectValue(val, selectPaths),
    };
    if (needsPostPagination) {
      yielded++;
      if (limit !== undefined && yielded >= limit) break;
    }
  }
  if (host.hooks.has("afterQuery")) {
    await host.hooks.run("afterQuery", parsed);
  }
}

export async function runRawQuery<Value, Columns extends Record<string, unknown>>(
  host: TableReadHost<Value>,
  query: FindQuery,
): Promise<PhysicalRecord<Columns, Value>[]> {
  const selectPaths = parseSelectPaths(query.select);
  const filterSoftDeleted = host.softDeleteEnabled && !query.includeDeleted;
  const needsPostPagination =
    filterSoftDeleted && (query.limit !== undefined || query.offset !== undefined);

  if (needsPostPagination) {
    const collected: PhysicalRecord<Columns, Value>[] = [];
    for await (const rec of streamRawEntries<Value, Columns>(host, query)) collected.push(rec);
    return collected;
  }

  const schema = await host.schemaDriver();
  let records: PhysicalRecord<Columns, Value>[];
  if (schema) {
    const { whereNode, findOpts } = await prepareSchemaQuery(
      query,
      schema.schema,
      host.softDeleteEnabled,
      host.namespace,
      host.hooks,
    );
    const rows = await schema.find(whereNode, findOpts);
    if (host.hooks.has("afterQuery")) {
      await host.hooks.run("afterQuery", {
        namespace: host.namespace,
        where: whereNode,
        options: findOpts,
      });
    }
    records = rows.map((row) => ({
      key: row.key,
      keys: row.columns as Partial<Columns>,
      value: deserialize<Value>(row.value),
    }));
  } else {
    const driver = await host.getDriver();
    const parsed = await prepareKvQuery(
      query,
      host.softDeleteEnabled,
      host.namespace,
      host.hooks,
    );
    const entries = await driver.find(
      parsed.where,
      parsed.options,
      namespacePrefix(host.scope),
    );
    if (host.hooks.has("afterQuery")) {
      await host.hooks.run("afterQuery", parsed);
    }
    recordAutoIndexPaths(host, driver, parsed.where, parsed.options?.sort);
    records = entries.map((entry) => ({
      key: toUserKey(host.scope, entry.key),
      keys: {} as Partial<Columns>,
      value: deserialize<Value>(entry.value),
    }));
  }

  if (filterSoftDeleted) {
    records = records.filter((rec) => !isSoftDeletedValue(rec.value));
  }
  if (selectPaths) {
    records = records.map((rec) => ({ ...rec, value: projectValue(rec.value, selectPaths) }));
  }
  return records;
}

export async function runCachedQuery<
  Value,
  T extends { key: string | number; value: Value },
>(
  host: TableReadHost<Value>,
  kind: "find" | "records",
  query: FindQuery,
  fetchRaw: () => Promise<T[]>,
): Promise<T[]> {
  const start = performance.now();
  await host.flushPendingBatchIfAny();
  const qKey = await host.cacheCoord.queryCacheKey(kind, query);

  if (qKey && host.cache) {
    const cached = await host.cache.get<T[]>(qKey);
    if (cached !== undefined) {
      host.metrics?.recordCache(true);
      const out = await host.applyAfterReadRows(cached);
      host.metrics?.recordRead(performance.now() - start, out.length > 0, undefined, host.namespace, kind);
      return out;
    }
    host.metrics?.recordCache(false);
  }

  const raw = await fetchRaw();
  if (qKey && host.cache) {
    host.cacheCoord.markQueryCachePopulated();
    await host.cache.set(qKey, raw, host.cacheCoord.queryCacheTtlMs);
  }
  const finalResult = await host.applyAfterReadRows(raw);
  host.metrics?.recordRead(
    performance.now() - start,
    finalResult.length > 0,
    undefined,
    host.namespace,
    kind,
  );
  return finalResult;
}

export async function runFind<Value>(
  host: TableReadHost<Value>,
  query: FindQuery = {},
): Promise<{ key: string; value: Value }[]> {
  return runCachedQuery(host, "find", query, async () =>
    (await runRawQuery(host, query)).map((rec) => ({
      key: String(rec.key),
      value: rec.value,
    })),
  );
}

export async function* runFindCursor<Value>(
  host: TableReadHost<Value>,
  query: FindQuery = {},
): AsyncGenerator<{ key: string; value: Value }, void, unknown> {
  const hasAfterRead = host.hooks.has("afterRead");
  for await (const rec of streamRawEntries(host, query)) {
    const key = String(rec.key);
    const value = hasAfterRead
      ? ((await host.applyAfterReadValue(key, rec.value)) as Value)
      : rec.value;
    yield { key, value };
  }
}

export async function runCount<Value>(
  host: TableReadHost<Value>,
  query: FindQuery = {},
): Promise<number> {
  const start = performance.now();
  await host.flushPendingBatchIfAny();
  const qKey = await host.cacheCoord.queryCacheKey("count", query);

  if (qKey && host.cache) {
    const cached = await host.cache.get<number>(qKey);
    if (cached !== undefined) {
      host.metrics?.recordCache(true);
      host.metrics?.recordRead(performance.now() - start, true, undefined, host.namespace, "count");
      return cached;
    }
    host.metrics?.recordCache(false);
  }

  let total = 0;
  const excludeSoftDeleted = host.softDeleteEnabled && !query.includeDeleted;
  const schema = await host.schemaDriver();
  if (schema) {
    const { whereNode } = await prepareSchemaQuery(
      query,
      schema.schema,
      host.softDeleteEnabled,
      host.namespace,
      host.hooks,
    );
    const effectiveWhere = excludeSoftDeleted ? withNotSoftDeleted(whereNode) : whereNode;
    total = schema.count
      ? await schema.count(effectiveWhere)
      : (await schema.find(effectiveWhere)).length;
  } else {
    const driver = await host.getDriver();
    const parsed = await prepareKvQuery(
      query,
      host.softDeleteEnabled,
      host.namespace,
      host.hooks,
    );
    const effectiveWhere = excludeSoftDeleted ? withNotSoftDeleted(parsed.where) : parsed.where;
    total = driver.count
      ? await driver.count(effectiveWhere, namespacePrefix(host.scope))
      : (await driver.find(effectiveWhere, undefined, namespacePrefix(host.scope))).length;
  }

  if (qKey && host.cache) {
    host.cacheCoord.markQueryCachePopulated();
    await host.cache.set(qKey, total, host.cacheCoord.queryCacheTtlMs);
  }
  host.metrics?.recordRead(performance.now() - start, true, undefined, host.namespace, "count");
  return total;
}

export async function runCountByColumn<Value>(
  host: TableReadHost<Value>,
  columnName: string,
): Promise<Record<string, number> | undefined> {
  await host.flushPendingBatchIfAny();
  const schema = await host.schemaDriver();
  if (!schema?.countByColumn) return undefined;
  return schema.countByColumn(columnName);
}

export async function runFindRecords<Value, Columns extends Record<string, unknown>>(
  host: TableReadHost<Value>,
  query: FindQuery = {},
): Promise<PhysicalRecord<Columns, Value>[]> {
  return runCachedQuery(host, "records", query, () => runRawQuery(host, query));
}

export async function* runFindRecordsCursor<Value, Columns extends Record<string, unknown>>(
  host: TableReadHost<Value>,
  query: FindQuery = {},
): AsyncGenerator<PhysicalRecord<Columns, Value>, void, unknown> {
  const hasAfterRead = host.hooks.has("afterRead");
  for await (const rec of streamRawEntries<Value, Columns>(host, query)) {
    if (hasAfterRead) {
      const val = await host.applyAfterReadValue(String(rec.key), rec.value);
      yield { ...rec, value: val as Value };
    } else {
      yield rec;
    }
  }
}

export async function runGetRecord<Value, Columns extends Record<string, unknown>>(
  host: TableReadHost<Value>,
  key: string | number,
): Promise<PhysicalRecord<Columns, Value> | undefined> {
  assertPrimitiveKey(key);
  const strKey = String(key);
  if (host.hasActiveUpdate(strKey)) await host.awaitActiveUpdatesForKeys([key]);
  await host.flushPendingBatchIfAny();
  const schema = await host.schemaDriver();
  if (!schema) {
    const value = await runGet(host, key);
    return value === undefined
      ? undefined
      : {
          key,
          keys: {} as Partial<Columns>,
          value,
        };
  }
  if (host.hooks.has("beforeRead")) {
    await host.hooks.run("beforeRead", {
      namespace: host.namespace,
      key: strKey,
      value: undefined,
    });
  }
  const record = await schema.getRecord(key);
  if (!record) return undefined;
  const rawVal = deserialize<Value>(record.value);
  if (host.softDeleteEnabled && isSoftDeletedValue(rawVal)) return undefined;
  return {
    key: record.key,
    keys: record.columns as Partial<Columns>,
    value: (await host.applyAfterReadValue(String(record.key), rawVal)) as Value,
  };
}

export async function runGetBy<Value, Columns extends Record<string, unknown>>(
  host: TableReadHost<Value>,
  keyName: string,
  keyValue: unknown,
): Promise<PhysicalRecord<Columns, Value> | undefined> {
  if (host.hasAnyActiveUpdate()) {
    await host.awaitAllActiveUpdates();
  }
  await host.flushPendingBatchIfAny();
  const schema = await host.schemaDriver();
  if (!schema) {
    throw new KvdbError(
      "UNSUPPORTED",
      `Cannot getBy on table "${host.schemaName ?? host.namespace}": not a physical schema table`,
    );
  }
  if (!schema.getRecordByKey) {
    throw new KvdbError("UNSUPPORTED", "Driver does not support getRecordByKey");
  }
  if (host.hooks.has("beforeRead")) {
    await host.hooks.run("beforeRead", {
      namespace: host.namespace,
      key: `${keyName}:${String(keyValue)}`,
      value: undefined,
    });
  }
  const record = await schema.getRecordByKey(keyName, keyValue);
  if (!record) return undefined;
  const rawVal = deserialize<Value>(record.value);
  if (host.softDeleteEnabled && isSoftDeletedValue(rawVal)) return undefined;
  return {
    key: record.key,
    keys: record.columns as Partial<Columns>,
    value: (await host.applyAfterReadValue(String(record.key), rawVal)) as Value,
  };
}
