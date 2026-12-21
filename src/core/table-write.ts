// Table write, update, batch-set, and atomic upsert helpers extracted from `table.ts`.
// No imports from `table.ts` or `table-read.ts` — all dependencies flow through `TableWriteHost`.

import { randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";
import type { Driver, SchemaTableDriver, UpdateResult } from "../drivers/types.js";
import type { Cache } from "../cache/cache.js";
import type { RawEntry } from "../cache/types.js";
import type { JsonValue } from "../types/json.js";
import type { HookRuntime } from "../plugins/runtime.js";
import type { KeyScope } from "./key.js";
import { toPhysicalKey } from "./key.js";
import { KvdbConflictError, KvdbError, KvdbSchemaError, KvdbSerializationError } from "./errors.js";
import { isImmediateExpiryTtl } from "./expiry.js";
import { deserialize, serializeFast } from "./serializer.js";
import { isSoftDeletedValue } from "./soft-delete.js";
import type { WriteBatcher } from "./batcher.js";
import type { MetricsCollector } from "../metrics/metrics.js";
import type { MultiKeySchema, TableSchema } from "./table-schema.js";
import {
  resolveSchemaKeysForSet,
  resolveSchemaKeysForUpdate,
  validateKeyValues,
} from "./table-schema.js";
import {
  applyPatch,
  assertPrimitiveKey,
  isPlainObject,
  safeClone,
  ttlFromExpiry,
} from "./table-mutations.js";
import type { InsertOptions, SetOptions, UpdateOptions, UpdatePatch } from "./table-mutations.js";

const SET_IF_ABSENT_EXISTS = Symbol("kvdb.table.setIfAbsentExists");
const UPDATE_TARGET_MISSING_ERRORS = new WeakSet<object>();

export function isUpdateTargetMissingError(err: unknown): boolean {
  return err instanceof Object && UPDATE_TARGET_MISSING_ERRORS.has(err);
}

export interface WriteEffectItem<Value> {
  strKey: string;
  cKey: string;
  value: Value;
  ttlMs?: number;
  skipCache?: boolean;
}

export interface TableWriteHost<Value> {
  scope: KeyScope;
  namespace: string;
  schemaName?: string;
  getSchema: () => TableSchema | MultiKeySchema | undefined;
  cache?: Cache;
  hooks: HookRuntime;
  metrics?: MetricsCollector;
  writeBatcher?: WriteBatcher<Value>;
  softDeleteEnabled: boolean;
  inFlightGetOrSet: Map<string, Promise<Value>>;
  isInTransaction: () => boolean;
  getDriver: () => Promise<Driver>;
  schemaDriver: () => Promise<SchemaTableDriver | undefined>;
  cacheKey: (key: string, isSchema: boolean) => string;
  bumpKeyMutation: (strKey: string) => void;
  bumpAllMutations: () => void;
  mutationToken: (strKey: string) => string;
  invalidateCachePrefix: (prefix: string) => Promise<void>;
  syncCacheOnWrite: (cKey: string, value: Value | undefined, ttlMs?: number, skipCache?: boolean) => Promise<void>;
  syncCacheBatch: (items: ReadonlyArray<{ cKey: string; value: Value | undefined; ttlMs?: number; skipCache?: boolean }>) => Promise<void>;
  invalidateQueryCache: () => Promise<void>;
  invalidateAllTableCaches: (isSchema: boolean) => Promise<void>;
  notifyWatch: (key: string, value: Value | undefined, type: "set" | "delete") => void;
  hasActivePubSub?: () => boolean;
  emitWriteEffects: (items: ReadonlyArray<WriteEffectItem<Value>>) => Promise<void>;
  hasActiveUpdate: (strKey: string) => boolean;
  hasAnyActiveUpdate: () => boolean;
  awaitActiveUpdatesForKeys: (keys: readonly (string | number)[]) => Promise<void>;
  awaitAllActiveUpdates: () => Promise<void>;
  runWithActiveUpdateLock: <T>(strKey: string, fn: () => Promise<T>) => Promise<T>;
  runWithActiveUpdateLocks: <T>(strKeys: readonly string[], fn: () => Promise<T>) => Promise<T>;
  flushPendingBatchIfAny: () => Promise<void>;
  get: (key: string | number, options?: { includeDeleted?: boolean; skipCache?: boolean }) => Promise<Value | undefined>;
  getByPrefix: (prefix: string) => Promise<{ key: string; value: Value }[]>;
}

function resolveDefaultValue<Value>(defaultOpt: Value | (() => Value) | undefined): Value {
  return (typeof defaultOpt === "function" ? (defaultOpt as () => Value)() : defaultOpt) as Value;
}

function createMissingTargetError<Value>(host: TableWriteHost<Value>, keyLabel: string): KvdbError {
  const err = new KvdbError(
    "QUERY",
    `Cannot update key "${keyLabel}" in namespace "${host.schemaName ?? host.namespace}": it does not exist`,
  );
  UPDATE_TARGET_MISSING_ERRORS.add(err);
  return err;
}

async function applyBeforeWrite<Value>(
  host: TableWriteHost<Value>,
  strKey: string,
  value: Value,
  ttlMs: number | undefined,
): Promise<{ value: Value; ttlMs: number | undefined }> {
  if (!host.hooks.has("beforeWrite")) return { value, ttlMs };
  const ran = await host.hooks.run("beforeWrite", {
    namespace: host.namespace,
    key: strKey,
    value: value as JsonValue,
    ttlMs,
  });
  return { value: ran.value as Value, ttlMs: ran.ttlMs };
}

function syncColumnsAfterBeforeWrite(
  schemaObj: TableSchema,
  value: unknown,
  currentColumns: Record<string, unknown>,
  explicitKeys: Record<string, unknown> | undefined,
  autoSync: boolean,
): Record<string, unknown> {
  // Always re-sync and re-validate after beforeWrite in case the hook mutated `value` in place
  const synced = resolveSchemaKeysForUpdate(schemaObj, value, currentColumns, explicitKeys, autoSync);
  return synced ? validateKeyValues(schemaObj, synced) : currentColumns;
}

function startBatchedWrite<Value>(
  host: TableWriteHost<Value>,
  key: string | number,
  strKey: string,
  value: Value,
  ttlMs: number | undefined,
  resolvedKeys: Record<string, unknown> | undefined,
  autoSyncKeys: boolean,
  skipCache?: boolean,
): Promise<void> {
  // Eagerly validate JSON serializability and schema columns so invalid input fails immediately
  const encodedValue = serializeFast(value as JsonValue);
  const tableSchema = host.getSchema();
  const validatedColumns = tableSchema ? validateKeyValues(tableSchema, resolvedKeys) : undefined;
  host.bumpKeyMutation(strKey);
  return host.writeBatcher!.enqueue({
    key, value, keys: resolvedKeys, autoSyncKeys, ttlMs, skipCache, encodedValue, validatedColumns,
  });
}

export async function runSet<Value, Columns extends Record<string, unknown>>(
  host: TableWriteHost<Value>,
  key: string | number,
  value: Value,
  options: SetOptions<Columns> = {},
): Promise<void> {
  assertPrimitiveKey(key);
  const start = performance.now();
  if (value === undefined) {
    throw new KvdbSerializationError(
      `Cannot store undefined at key "${String(key)}". Use table.delete() to remove a key.`,
    );
  }
  const strKey = String(key);

  const explicitKeys = options.keys as Record<string, unknown> | undefined;
  const autoSync = options.autoSyncKeys !== false;
  const tableSchema = host.getSchema();
  const isBatched = Boolean(host.writeBatcher && !host.isInTransaction());
  // Sync fast-path: atomic in single-threaded JS when no lock, backpressure flush, or beforeWrite hook is active.
  if (
    isBatched &&
    host.writeBatcher!.pendingCount < host.writeBatcher!.maxBufferSize &&
    !host.hasActiveUpdate(strKey) &&
    !host.hooks.has("beforeWrite")
  ) {
    const resolvedKeys = tableSchema
      ? resolveSchemaKeysForSet(tableSchema, value, explicitKeys, autoSync, value)
      : explicitKeys;
    await startBatchedWrite(host, key, strKey, value, options.ttlMs, resolvedKeys, autoSync, options.skipCache);
    host.notifyWatch(strKey, value, "set");
    host.metrics?.recordWrite(performance.now() - start, true, strKey, host.namespace, "set");
    return;
  }
  // Release lock after enqueue (before flush timer) so same-key writes coalesce and RYW reads never stall.
  const batched = await host.runWithActiveUpdateLock(strKey, async (): Promise<{ flush?: Promise<void>; value?: Value }> => {
    const before = host.hooks.has("beforeWrite") ? await applyBeforeWrite(host, strKey, value, options.ttlMs) : { value, ttlMs: options.ttlMs };
    if (host.writeBatcher && !host.isInTransaction()) {
      const resolvedKeys = tableSchema ? resolveSchemaKeysForSet(tableSchema, before.value, explicitKeys, autoSync, value) : explicitKeys;
      return { flush: startBatchedWrite(host, key, strKey, before.value, before.ttlMs, resolvedKeys, autoSync, options.skipCache), value: before.value };
    }
    host.bumpKeyMutation(strKey);
    const schema = await host.schemaDriver();
    const cKey = host.cacheKey(strKey, Boolean(schema));
    const encoded = serializeFast(before.value as JsonValue);
    if (schema) {
      const resolvedKeys = resolveSchemaKeysForSet(schema.schema, before.value, explicitKeys, autoSync, value);
      await schema.setRecord(key, encoded, validateKeyValues(schema.schema, resolvedKeys), before.ttlMs);
    } else {
      await (await host.getDriver()).set(cKey, encoded, before.ttlMs);
    }
    await host.emitWriteEffects([{ strKey, cKey, value: before.value, ttlMs: before.ttlMs, skipCache: options.skipCache }]);
    return {};
  });
  if (batched.flush) {
    await batched.flush;
    host.notifyWatch(strKey, batched.value, "set");
  }

  host.metrics?.recordWrite(performance.now() - start, true, strKey, host.namespace, "set");
}

async function enqueuePendingUpdate<Value, Columns extends Record<string, unknown>>(
  host: TableWriteHost<Value>,
  key: string | number,
  strKey: string,
  written: Value,
  effectiveTtl: number | undefined,
  existingColumns: Record<string, unknown> | undefined,
  options: UpdateOptions<Columns, Value>,
  isFreshUpsert: boolean,
): Promise<Value> {
  const explicitKeys = options.keys as Record<string, unknown> | undefined;
  const autoSync = options.autoSyncKeys !== false;
  const before = host.hooks.has("beforeWrite")
    ? await applyBeforeWrite(host, strKey, written, effectiveTtl)
    : { value: written, ttlMs: effectiveTtl };
  const tableSchema = host.getSchema();
  const finalKeys = tableSchema
    ? isFreshUpsert
      ? resolveSchemaKeysForSet(tableSchema, before.value, explicitKeys, autoSync, written)
      : resolveSchemaKeysForUpdate(tableSchema, before.value, existingColumns, explicitKeys, autoSync)
    : (explicitKeys ?? existingColumns);
  await startBatchedWrite(host, key, strKey, before.value, before.ttlMs, finalKeys, autoSync, options.skipCache);
  host.notifyWatch(strKey, before.value, "set");
  return before.value;
}

function computeUpdateMutation<Value, Columns extends Record<string, unknown>>(
  host: TableWriteHost<Value>,
  current: { value: string; expiresAt?: number; columns?: Record<string, unknown> } | undefined,
  keyLabel: string,
  patch: UpdatePatch<Value>,
  options: UpdateOptions<Columns, Value>,
  schemaObj?: TableSchema,
): { written: Value; writtenTtl: number | undefined; result: UpdateResult } {
  const parsedVal = current ? deserialize<Value>(current.value) : undefined;
  const effectivelyMissing =
    current === undefined ||
    (host.softDeleteEnabled && !options.includeDeleted && isSoftDeletedValue(parsedVal));
  const explicitKeys = options.keys as Record<string, unknown> | undefined;
  const autoSync = options.autoSyncKeys !== false;

  if (effectivelyMissing) {
    if (!options.upsert) throw createMissingTargetError(host, keyLabel);
    const written = applyPatch(resolveDefaultValue(options.default), patch);
    const writtenTtl = options.ttlMs;
    // Do not inherit stale secondary keys from a soft-deleted record on upsert
    let colsToWrite = schemaObj
      ? resolveSchemaKeysForSet(schemaObj, written, explicitKeys, autoSync)
      : undefined;
    if (schemaObj && current !== undefined) {
      // Explicitly clear omitted columns so drivers that merge `current.columns` cannot resurrect stale values
      const schemaKeys = schemaObj.keys;
      const cleared: Record<string, unknown> = colsToWrite ? { ...colsToWrite } : {};
      for (const [k, def] of Object.entries(schemaKeys)) {
        if (!Object.hasOwn(cleared, k)) {
          if (def.default !== undefined) cleared[k] = def.default;
          else if (def.nullable !== false) cleared[k] = null;
        }
      }
      colsToWrite = cleared;
    }
    return {
      written,
      writtenTtl,
      result: {
        value: serializeFast(written as JsonValue),
        ttlMs: writtenTtl,
        columns: schemaObj ? validateKeyValues(schemaObj, colsToWrite) : undefined,
      },
    };
  }

  const written = applyPatch(parsedVal as Value, patch);
  const writtenTtl = options.ttlMs ?? ttlFromExpiry(current.expiresAt);
  const colsToUpdate = schemaObj
    ? resolveSchemaKeysForUpdate(schemaObj, written, current.columns, explicitKeys, autoSync)
    : undefined;
  return {
    written,
    writtenTtl,
    result: {
      value: serializeFast(written as JsonValue),
      ttlMs: writtenTtl,
      columns: schemaObj && colsToUpdate ? validateKeyValues(schemaObj, colsToUpdate) : undefined,
    },
  };
}

async function executeDirectUpdate<Value, Columns extends Record<string, unknown>>(
  host: TableWriteHost<Value>,
  key: string | number,
  strKey: string,
  patch: UpdatePatch<Value>,
  options: UpdateOptions<Columns, Value>,
): Promise<Value> {
  host.bumpKeyMutation(strKey);
  const schema = await host.schemaDriver();
  const cKey = host.cacheKey(strKey, Boolean(schema));
  let written!: Value;
  let writtenTtl: number | undefined;
  const hasBeforeWrite = host.hooks.has("beforeWrite");

  if (schema) {
    if (schema.updateRecord && !hasBeforeWrite) {
      await schema.updateRecord(key, (current) => {
        const out = computeUpdateMutation(host, current, strKey, patch, options, schema.schema);
        written = out.written;
        writtenTtl = out.writtenTtl;
        return out.result;
      });
    } else {
      const runWithBeforeWrite = async () => {
        const record = await schema.getRecord(key);
        const out = computeUpdateMutation(host, record, strKey, patch, options, schema.schema);
        written = out.written;
        writtenTtl = out.writtenTtl;
        let encoded = out.result.value;
        let columnsToWrite = out.result.columns ?? record?.columns ?? {};
        if (hasBeforeWrite) {
          const before = await applyBeforeWrite(host, strKey, written, writtenTtl);
          written = before.value;
          writtenTtl = before.ttlMs;
          encoded = serializeFast(written as JsonValue);
          const explicitKeys = options.keys as Record<string, unknown> | undefined;
          columnsToWrite = syncColumnsAfterBeforeWrite(
            schema.schema,
            written,
            columnsToWrite,
            explicitKeys,
            options.autoSyncKeys !== false,
          );
        }
        await schema.setRecord(key, encoded, columnsToWrite, writtenTtl);
      };
      const driver = hasBeforeWrite && !host.isInTransaction() ? await host.getDriver() : undefined;
      if (driver?.transaction) {
        await driver.transaction(runWithBeforeWrite);
      } else {
        await runWithBeforeWrite();
      }
    }
  } else {
    const driver = await host.getDriver();
    const mutate = (current: RawEntry | undefined): UpdateResult => {
      const out = computeUpdateMutation(host, current, strKey, patch, options);
      written = out.written;
      writtenTtl = out.writtenTtl;
      return out.result;
    };
    if (driver.update && !hasBeforeWrite) {
      await driver.update(cKey, mutate);
    } else {
      const runWithBeforeWrite = async () => {
        const res = mutate(await driver.get(cKey));
        let encoded = res.value;
        if (hasBeforeWrite) {
          const before = await applyBeforeWrite(host, strKey, written, writtenTtl);
          written = before.value;
          writtenTtl = before.ttlMs;
          encoded = serializeFast(written as JsonValue);
        }
        await driver.set(cKey, encoded, writtenTtl);
      };
      if (hasBeforeWrite && !host.isInTransaction() && driver.transaction) {
        await driver.transaction(runWithBeforeWrite);
      } else {
        await runWithBeforeWrite();
      }
    }
  }

  await host.emitWriteEffects([
    { strKey, cKey, value: written, ttlMs: writtenTtl, skipCache: options.skipCache },
  ]);
  return written;
}

export async function runUpdate<Value, Columns extends Record<string, unknown>>(
  host: TableWriteHost<Value>,
  key: string | number,
  patch: UpdatePatch<Value>,
  options: UpdateOptions<Columns, Value> = {},
): Promise<Value> {
  assertPrimitiveKey(key);
  const start = performance.now();
  const strKey = String(key);

  const updated = await host.runWithActiveUpdateLock(strKey, async () => {
    if (host.writeBatcher && !host.isInTransaction()) {
      const pending = host.writeBatcher.getPending(key);
      if (pending) {
        const now = Date.now();
        const pendingExpired =
          pending.type === "set" &&
          pending.item?.ttlMs !== undefined &&
          (isImmediateExpiryTtl(pending.item.ttlMs) ||
            now - (pending.item.enqueuedAt ?? 0) >= pending.item.ttlMs);
        const pendingSoftDeleted =
          host.softDeleteEnabled &&
          !options.includeDeleted &&
          pending.type === "set" &&
          isSoftDeletedValue(pending.item?.value);
        if (pending.type === "delete" || pendingExpired || pendingSoftDeleted) {
          if (!options.upsert) throw createMissingTargetError(host, strKey);
          const written = applyPatch(resolveDefaultValue(options.default), patch);
          return enqueuePendingUpdate(host, key, strKey, written, options.ttlMs, undefined, options, true);
        }
        const written = applyPatch(safeClone(pending.item?.value as Value), patch);
        const remainingPendingTtl =
          pending.item?.ttlMs !== undefined
            ? Math.max(0, pending.item.ttlMs - (now - (pending.item.enqueuedAt ?? now)))
            : undefined;
        const ttl = options.ttlMs ?? remainingPendingTtl;
        return enqueuePendingUpdate(host, key, strKey, written, ttl, pending.item?.keys, options, false);
      }
      if (host.writeBatcher.hasPending(key) || host.writeBatcher.getInFlight(key)) {
        await host.writeBatcher.flush();
      }
    }
    return executeDirectUpdate(host, key, strKey, patch, options);
  });

  host.metrics?.recordWrite(performance.now() - start, true, strKey, host.namespace, "update");
  return updated;
}

export async function runUpdateRecord<Value, Columns extends Record<string, unknown>>(
  host: TableWriteHost<Value>,
  key: string | number,
  mutate: (
    current: { value: Value; keys: Columns; expiresAt?: number } | undefined,
  ) => {
    value?: Value;
    keys?: Partial<Columns>;
    ttlMs?: number;
    autoSyncKeys?: boolean;
  },
): Promise<{ value: Value; keys: Columns }> {
  assertPrimitiveKey(key);
  const start = performance.now();
  const strKey = String(key);

  const outcome = await host.runWithActiveUpdateLock(strKey, async () => {
    await host.flushPendingBatchIfAny();
    host.bumpKeyMutation(strKey);
    const schema = await host.schemaDriver();
    if (!schema) {
      throw new KvdbError(
        "CONFIG",
        `Cannot call updateRecord() on table "${host.namespace}": table is not a Schema Table.`,
      );
    }

    const cKey = host.cacheKey(strKey, true);
    let finalValue!: Value;
    let finalColumns!: Columns;
    let finalTtl: number | undefined;
    let lastExplicitKeys: Record<string, unknown> | undefined;
    let lastAutoSync = true;
    const hasBeforeWrite = host.hooks.has("beforeWrite");

    const buildMutation = (
      current: { value: string; columns: Record<string, unknown>; expiresAt?: number } | undefined,
    ): UpdateResult => {
      const decoded = current ? deserialize<Value>(current.value) : undefined;
      const isSoftDeleted = host.softDeleteEnabled && isSoftDeletedValue(decoded);
      const parsedCurrent =
        current && !isSoftDeleted
          ? {
              value: decoded as Value,
              keys: current.columns as Columns,
              expiresAt: current.expiresAt,
            }
          : undefined;
      const mutation = mutate(parsedCurrent);
      finalValue =
        mutation.value !== undefined
          ? mutation.value
          : parsedCurrent
            ? parsedCurrent.value
            : (undefined as unknown as Value);
      const explicitMutationKeys = mutation.keys as Record<string, unknown> | undefined;
      lastExplicitKeys = explicitMutationKeys;
      lastAutoSync = mutation.autoSyncKeys !== false;
      const clearedSoftDeleteKeys = isSoftDeleted
        ? Object.fromEntries(
            Object.entries(schema.schema.keys)
              .filter(([k, def]) => def.nullable !== false && !(explicitMutationKeys && k in explicitMutationKeys))
              .map(([k]) => [k, null]),
          )
        : undefined;
      const effectiveExplicitKeys = clearedSoftDeleteKeys
        ? { ...clearedSoftDeleteKeys, ...(explicitMutationKeys ?? {}) }
        : lastExplicitKeys;
      lastExplicitKeys = effectiveExplicitKeys;
      const mergedCols =
        resolveSchemaKeysForUpdate(
          schema.schema,
          finalValue,
          parsedCurrent?.keys,
          effectiveExplicitKeys,
          lastAutoSync,
        ) ?? ({ ...(parsedCurrent?.keys ?? {}), ...(effectiveExplicitKeys ?? {}) } as Record<string, unknown>);
      const validatedCols = validateKeyValues(schema.schema, mergedCols);
      finalColumns = validatedCols as Columns;
      finalTtl =
        mutation.ttlMs ??
        (parsedCurrent?.expiresAt !== undefined ? ttlFromExpiry(parsedCurrent.expiresAt) : undefined);
      return { value: serializeFast(finalValue as JsonValue), columns: validatedCols, ttlMs: finalTtl };
    };

    if (schema.updateRecord && !hasBeforeWrite) {
      await schema.updateRecord(key, buildMutation);
    } else {
      const runWithBeforeWrite = async () => {
        const next = buildMutation(await schema.getRecord(key));
        let encoded = next.value;
        let columnsToWrite = next.columns ?? {};
        if (hasBeforeWrite) {
          const before = await applyBeforeWrite(host, strKey, finalValue, finalTtl);
          finalValue = before.value;
          finalTtl = before.ttlMs;
          encoded = serializeFast(finalValue as JsonValue);
          columnsToWrite = syncColumnsAfterBeforeWrite(
            schema.schema,
            finalValue,
            columnsToWrite,
            lastExplicitKeys,
            lastAutoSync,
          );
          finalColumns = columnsToWrite as Columns;
        }
        await schema.setRecord(key, encoded, columnsToWrite, finalTtl);
      };
      const driver = hasBeforeWrite && !host.isInTransaction() ? await host.getDriver() : undefined;
      if (driver?.transaction) {
        await driver.transaction(runWithBeforeWrite);
      } else {
        await runWithBeforeWrite();
      }
    }

    await host.emitWriteEffects([{ strKey, cKey, value: finalValue, ttlMs: finalTtl }]);
    return { value: finalValue, keys: finalColumns };
  });

  host.metrics?.recordWrite(performance.now() - start, true, strKey, host.namespace, "updateRecord");
  return outcome;
}

export async function runSetMany<Value>(
  host: TableWriteHost<Value>,
  items: {
    key: string | number;
    value: Value;
    ttlMs?: number;
    keys?: Record<string, unknown>;
    autoSyncKeys?: boolean;
  }[],
): Promise<void> {
  for (const item of items) assertPrimitiveKey(item.key);
  if (items.length === 0) return;
  const start = performance.now();
  const uniqueKeys = Array.from(new Set(items.map((i) => String(i.key))));

  await host.runWithActiveUpdateLocks(uniqueKeys, async () => {
    await host.flushPendingBatchIfAny();
    for (const k of uniqueKeys) host.bumpKeyMutation(k);

    const effectiveItems = host.hooks.has("beforeWrite")
      ? await Promise.all(items.map(async (item) => ({
          ...item,
          ...(await applyBeforeWrite(host, String(item.key), item.value, item.ttlMs)),
        })))
      : items;

    const schema = await host.schemaDriver();
    const isSchema = Boolean(schema);
    if (schema) {
      const recordsToSet = effectiveItems.map((item, idx) => {
        const explicitKeys = item.keys as Record<string, unknown> | undefined;
        const resolvedKeys = resolveSchemaKeysForSet(
          schema.schema,
          item.value,
          explicitKeys,
          item.autoSyncKeys !== false,
          items[idx]!.value,
        );
        return {
          key: item.key,
          value: serializeFast(item.value as JsonValue),
          columns: validateKeyValues(schema.schema, resolvedKeys),
          ttlMs: item.ttlMs,
        };
      });
      if (schema.setRecords) {
        await schema.setRecords(recordsToSet);
      } else {
        for (const r of recordsToSet) await schema.setRecord(r.key, r.value, r.columns, r.ttlMs);
      }
    } else {
      const driver = await host.getDriver();
      const entries = effectiveItems.map((item) => ({
        key: toPhysicalKey(host.scope, String(item.key)),
        value: serializeFast(item.value as JsonValue),
        ttlMs: item.ttlMs,
      }));
      if (driver.setMany) await driver.setMany(entries);
      else {
        for (const entry of entries) await driver.set(entry.key, entry.value, entry.ttlMs);
      }
    }

    await host.emitWriteEffects(
      effectiveItems.map((item) => ({
        strKey: String(item.key),
        cKey: host.cacheKey(String(item.key), isSchema),
        value: item.value,
        ttlMs: item.ttlMs,
      })),
    );
  });
  host.metrics?.recordWrite(performance.now() - start, true, undefined, host.namespace, "setMany");
}

export async function runGetOrSet<Value, Columns extends Record<string, unknown>>(
  host: TableWriteHost<Value>,
  key: string | number,
  factory: () => Value | Promise<Value>,
  options: SetOptions<Columns> = {},
): Promise<Value> {
  assertPrimitiveKey(key);
  const existing = await host.get(key, { skipCache: options.skipCache });
  if (existing !== undefined) return existing;

  const strKey = String(key);
  const inFlight = host.inFlightGetOrSet.get(strKey);
  if (inFlight) return inFlight;

  const task = (async (): Promise<Value> => {
    const startToken = host.mutationToken(strKey);
    const doubleChecked = await host.get(key, { skipCache: options.skipCache });
    if (doubleChecked !== undefined) return doubleChecked;
    const produced = await factory();
    if (produced === undefined) {
      throw new KvdbSerializationError(
        `getOrSet("${strKey}") factory returned undefined; return a JSON-serializable value instead`,
      );
    }
    if (host.hasActiveUpdate(strKey)) {
      await host.awaitActiveUpdatesForKeys([key]);
    }
    if (host.mutationToken(strKey) !== startToken) {
      // A concurrent set/delete/clear ran while factory() was executing;
      // do not overwrite it. Return latest stored value if present.
      const latest = await host.get(key, { skipCache: options.skipCache });
      return latest !== undefined ? latest : produced;
    }
    await runSet(host, key, produced, options);
    return produced;
  })();

  host.inFlightGetOrSet.set(strKey, task);
  try {
    return await task;
  } finally {
    host.inFlightGetOrSet.delete(strKey);
  }
}

export async function runTrySetIfAbsent<Value, Columns extends Record<string, unknown>>(
  host: TableWriteHost<Value>,
  key: string | number,
  value: Value,
  options: SetOptions<Columns> = {},
): Promise<{ inserted: boolean; value?: Value }> {
  assertPrimitiveKey(key);
  if (value === undefined) {
    throw new KvdbError("QUERY", "Cannot insert undefined value with setIfAbsent()/insert()");
  }
  try {
    const written = await runUpdate(
      host,
      key,
      (curr) => {
        if (curr !== undefined) throw SET_IF_ABSENT_EXISTS;
        return value;
      },
      { ...options, upsert: true },
    );
    return { inserted: true, value: written };
  } catch (err) {
    if (err === SET_IF_ABSENT_EXISTS) return { inserted: false };
    throw err;
  }
}

export async function runInsert<Value, Columns extends Record<string, unknown>>(
  host: TableWriteHost<Value>,
  value: Value,
  options: InsertOptions<Columns> = {},
): Promise<{ key: string | number; value: Value; keys: Partial<Columns> }> {
  const schemaDriver = await host.schemaDriver();
  const activeSchema = schemaDriver?.schema ?? host.getSchema();
  let targetKey: string | number;

  if (options.key !== undefined) {
    assertPrimitiveKey(options.key);
    targetKey = options.key;
  } else if (activeSchema) {
    const pkName = activeSchema.primaryKey?.name ?? "key";
    const pkType = activeSchema.primaryKey?.type ?? "string";
    const candidate =
      isPlainObject(value) && Object.hasOwn(value, pkName) ? value[pkName] : undefined;

    if (pkType === "integer") {
      if (typeof candidate !== "number" || !Number.isSafeInteger(candidate)) {
        throw new KvdbSchemaError(
          `insert() requires an integer primary key "${pkName}" via options.key or value.${pkName}`,
        );
      }
      targetKey = candidate;
    } else {
      targetKey =
        typeof candidate === "string" && candidate.length > 0 ? candidate : randomUUID();
    }
  } else {
    targetKey = randomUUID();
  }

  const { key: _ignoredKey, ...setOpts } = options;
  const explicitKeys = options.keys as Record<string, unknown> | undefined;
  const autoSync = options.autoSyncKeys !== false;
  const precomputedCols = activeSchema
    ? (validateKeyValues(
        activeSchema,
        resolveSchemaKeysForSet(activeSchema, value, explicitKeys, autoSync),
      ) as Partial<Columns>)
    : ({} as Partial<Columns>);

  const outcome = await runTrySetIfAbsent(
    host,
    targetKey,
    value,
    activeSchema ? { ...setOpts, keys: precomputedCols, autoSyncKeys: false } : setOpts,
  );
  if (!outcome.inserted) {
    throw new KvdbConflictError(
      `Key "${String(targetKey)}" already exists in table "${host.namespace}"`,
    );
  }

  return { key: targetKey, value: outcome.value as Value, keys: precomputedCols };
}
