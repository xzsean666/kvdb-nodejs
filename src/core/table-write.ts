// Table write, update, delete, lifecycle, and atomic upsert helpers extracted from `table.ts`.
// No imports from `table.ts` or `table-read.ts` — all dependencies flow through `TableWriteHost`.

import { randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";
import type { Driver, SchemaTableDriver, UpdateResult } from "../drivers/types.js";
import type { Cache } from "../cache/cache.js";
import type { RawEntry } from "../cache/types.js";
import type { JsonValue } from "../types/json.js";
import type { HookRuntime } from "../plugins/runtime.js";
import type { KeyScope } from "./key.js";
import { namespacePrefix, toPhysicalKey, toPhysicalPrefix } from "./key.js";
import { KvdbConflictError, KvdbError, KvdbSchemaError } from "./errors.js";
import { deserialize, serializeFast } from "./serializer.js";
import { isSoftDeletedValue, markSoftDeleted, unwrapSoftDeleted } from "./soft-delete.js";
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

const MUTATE_SKIP = Symbol("kvdb.table.mutateSkip");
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
  syncCacheOnWrite: (
    cKey: string,
    value: Value | undefined,
    ttlMs?: number,
    skipCache?: boolean,
  ) => Promise<void>;
  syncCacheBatch: (
    items: ReadonlyArray<{ cKey: string; value: Value | undefined; ttlMs?: number; skipCache?: boolean }>,
  ) => Promise<void>;
  invalidateQueryCache: () => Promise<void>;
  invalidateAllTableCaches: (isSchema: boolean) => Promise<void>;
  notifyWatch: (key: string, value: Value | undefined, type: "set" | "delete") => void;
  emitWriteEffects: (items: ReadonlyArray<WriteEffectItem<Value>>) => Promise<void>;
  hasActiveUpdate: (strKey: string) => boolean;
  hasAnyActiveUpdate: () => boolean;
  awaitActiveUpdatesForKeys: (keys: readonly (string | number)[]) => Promise<void>;
  awaitAllActiveUpdates: () => Promise<void>;
  runWithActiveUpdateLock: <T>(strKey: string, fn: () => Promise<T>) => Promise<T>;
  flushPendingBatchIfAny: () => Promise<void>;
  get: (
    key: string | number,
    options?: { includeDeleted?: boolean; skipCache?: boolean },
  ) => Promise<Value | undefined>;
  getByPrefix: (prefix: string) => Promise<{ key: string; value: Value }[]>;
}

function resolveDefaultValue<Value>(defaultOpt: Value | (() => Value) | undefined): Value {
  return (typeof defaultOpt === "function" ? (defaultOpt as () => Value)() : defaultOpt) as Value;
}

export async function runSet<Value, Columns extends Record<string, unknown>>(
  host: TableWriteHost<Value>,
  key: string | number,
  value: Value,
  options: SetOptions<Columns> = {},
): Promise<void> {
  assertPrimitiveKey(key);
  const start = performance.now();
  // KD-7: storing undefined is a deletion.
  if (value === undefined) {
    await runDelete(host, key);
    return;
  }
  const strKey = String(key);
  if (host.hasActiveUpdate(strKey)) await host.awaitActiveUpdatesForKeys([key]);

  const before = host.hooks.has("beforeWrite")
    ? await host.hooks.run("beforeWrite", {
        namespace: host.namespace,
        key: strKey,
        value: value as JsonValue,
        ttlMs: options.ttlMs,
      })
    : { namespace: host.namespace, key: strKey, value: value as JsonValue, ttlMs: options.ttlMs };

  const tableSchema = host.getSchema();
  if (host.writeBatcher && !host.isInTransaction()) {
    // Eagerly validate JSON serializability and schema columns so invalid input fails immediately
    const encodedValue = serializeFast(before.value);
    const explicitKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
    const autoSync = options.autoSyncKeys !== false;
    const resolvedKeys = tableSchema
      ? resolveSchemaKeysForSet(tableSchema, before.value, explicitKeys, autoSync, value)
      : explicitKeys;
    const validatedColumns = tableSchema
      ? validateKeyValues(tableSchema, resolvedKeys)
      : undefined;
    await host.writeBatcher.enqueue({
      key,
      value: before.value as Value,
      keys: resolvedKeys,
      autoSyncKeys: autoSync,
      ttlMs: before.ttlMs,
      skipCache: options.skipCache,
      encodedValue,
      validatedColumns,
    });
    host.bumpKeyMutation(strKey);
    host.notifyWatch(strKey, before.value as Value, "set");
    host.metrics?.recordWrite(performance.now() - start, true, strKey, host.namespace, "set");
    return;
  }

  host.bumpKeyMutation(strKey);
  const schema = await host.schemaDriver();
  const cKey = host.cacheKey(strKey, Boolean(schema));
  if (schema) {
    const explicitKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
    const resolvedKeys = resolveSchemaKeysForSet(
      schema.schema,
      before.value,
      explicitKeys,
      options.autoSyncKeys !== false,
      value,
    );
    const columns = validateKeyValues(schema.schema, resolvedKeys);
    await schema.setRecord(key, serializeFast(before.value), columns, before.ttlMs);
  } else {
    const driver = await host.getDriver();
    await driver.set(cKey, serializeFast(before.value), before.ttlMs);
  }

  await host.emitWriteEffects([
    {
      strKey,
      cKey,
      value: before.value as Value,
      ttlMs: before.ttlMs,
      skipCache: options.skipCache,
    },
  ]);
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
  const explicitKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
  const autoSync = options.autoSyncKeys !== false;
  const before = host.hooks.has("beforeWrite")
    ? await host.hooks.run("beforeWrite", {
        namespace: host.namespace,
        key: strKey,
        value: written as JsonValue,
        ttlMs: effectiveTtl,
      })
    : { namespace: host.namespace, key: strKey, value: written as JsonValue, ttlMs: effectiveTtl };
  const encodedValue = serializeFast(before.value);
  const tableSchema = host.getSchema();
  const finalKeys = tableSchema
    ? isFreshUpsert
      ? resolveSchemaKeysForSet(tableSchema, before.value, explicitKeys, autoSync, written)
      : resolveSchemaKeysForUpdate(tableSchema, before.value, existingColumns, explicitKeys, autoSync)
    : (explicitKeys ?? existingColumns);
  const validatedColumns = tableSchema
    ? validateKeyValues(tableSchema, finalKeys)
    : undefined;
  await host.writeBatcher!.enqueue({
    key,
    value: before.value as Value,
    keys: finalKeys,
    autoSyncKeys: autoSync,
    ttlMs: before.ttlMs,
    skipCache: options.skipCache,
    encodedValue,
    validatedColumns,
  });
  host.bumpKeyMutation(strKey);
  host.notifyWatch(strKey, before.value as Value, "set");
  return before.value as Value;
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
    current === undefined || (host.softDeleteEnabled && isSoftDeletedValue(parsedVal));
  if (effectivelyMissing) {
    if (!options.upsert) {
      const err = new KvdbError(
        "QUERY",
        `Cannot update key "${keyLabel}" in namespace "${host.schemaName ?? host.namespace}": it does not exist`,
      );
      UPDATE_TARGET_MISSING_ERRORS.add(err);
      throw err;
    }
    const base = resolveDefaultValue(options.default);
    const written = applyPatch(base, patch);
    const writtenTtl = options.ttlMs;
    const explicitKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
    // Do not inherit stale secondary keys from a soft-deleted record on upsert
    let colsToWrite = schemaObj
      ? resolveSchemaKeysForSet(
          schemaObj,
          written,
          explicitKeys,
          options.autoSyncKeys !== false,
        )
      : undefined;
    if (schemaObj && current !== undefined) {
      // Explicitly clear omitted columns so drivers that merge `current.columns` cannot resurrect stale values
      const schemaKeys = schemaObj.keys ?? schemaObj.columns ?? {};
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
  const explicitKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
  const colsToUpdate = schemaObj
    ? resolveSchemaKeysForUpdate(
        schemaObj,
        written,
        current.columns,
        explicitKeys,
        options.autoSyncKeys !== false,
      )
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
      const record = await schema.getRecord(key);
      const out = computeUpdateMutation(host, record, strKey, patch, options, schema.schema);
      written = out.written;
      writtenTtl = out.writtenTtl;
      let encoded = out.result.value;
      let columnsToWrite = out.result.columns ?? record?.columns ?? {};
      if (hasBeforeWrite) {
        const before = await host.hooks.run("beforeWrite", {
          namespace: host.namespace,
          key: strKey,
          value: written as JsonValue,
          ttlMs: writtenTtl,
        });
        written = before.value as Value;
        writtenTtl = before.ttlMs;
        encoded = serializeFast(written as JsonValue);
        const explicitKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
        // Always re-sync and re-validate after beforeWrite in case the hook mutated `written` in place
        const synced = resolveSchemaKeysForUpdate(
          schema.schema,
          written,
          columnsToWrite,
          explicitKeys,
          options.autoSyncKeys !== false,
        );
        if (synced) {
          columnsToWrite = validateKeyValues(schema.schema, synced);
        }
      }
      await schema.setRecord(key, encoded, columnsToWrite, writtenTtl);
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
      const res = mutate(await driver.get(cKey));
      let encoded = res.value;
      if (hasBeforeWrite) {
        const before = await host.hooks.run("beforeWrite", {
          namespace: host.namespace,
          key: strKey,
          value: written as JsonValue,
          ttlMs: writtenTtl,
        });
        written = before.value as Value;
        writtenTtl = before.ttlMs;
        encoded = serializeFast(written as JsonValue);
      }
      await driver.set(cKey, encoded, writtenTtl);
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
        const pendingExpired =
          pending.type === "set" &&
          pending.item?.ttlMs !== undefined &&
          Date.now() - (pending.item.enqueuedAt ?? 0) >= pending.item.ttlMs;
        const pendingSoftDeleted =
          host.softDeleteEnabled &&
          pending.type === "set" &&
          isSoftDeletedValue(pending.item?.value);
        if (pending.type === "delete" || pendingExpired || pendingSoftDeleted) {
          if (!options.upsert) {
            const err = new KvdbError(
              "QUERY",
              `Cannot update key "${key}" in namespace "${host.schemaName ?? host.namespace}": it does not exist`,
            );
            UPDATE_TARGET_MISSING_ERRORS.add(err);
            throw err;
          }
          const base = resolveDefaultValue(options.default);
          const written = applyPatch(base, patch);
          return enqueuePendingUpdate(host, key, strKey, written, options.ttlMs, undefined, options, true);
        }
        const clonedPending = safeClone(pending.item?.value as Value);
        const written = applyPatch(clonedPending, patch);
        const remainingPendingTtl =
          pending.item?.ttlMs !== undefined
            ? Math.max(0, pending.item.ttlMs - (Date.now() - (pending.item.enqueuedAt ?? Date.now())))
            : undefined;
        const effectiveTtl = options.ttlMs ?? remainingPendingTtl;
        return enqueuePendingUpdate(
          host,
          key,
          strKey,
          written,
          effectiveTtl,
          pending.item?.keys,
          options,
          false,
        );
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
    current: { value: Value; columns: Columns; keys: Columns; expiresAt?: number } | undefined,
  ) => {
    value?: Value;
    keys?: Partial<Columns>;
    columns?: Partial<Columns>;
    ttlMs?: number;
    autoSyncKeys?: boolean;
  },
): Promise<{ value: Value; columns: Columns; keys: Columns }> {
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
              columns: current.columns as Columns,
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
      const explicitMutationKeys = (mutation.keys ?? mutation.columns) as
        | Record<string, unknown>
        | undefined;
      lastExplicitKeys = explicitMutationKeys;
      lastAutoSync = mutation.autoSyncKeys !== false;
      const mergedCols =
        resolveSchemaKeysForUpdate(
          schema.schema,
          finalValue,
          parsedCurrent?.columns,
          explicitMutationKeys,
          lastAutoSync,
        ) ??
        ({
          ...(parsedCurrent ? parsedCurrent.columns : {}),
          ...(explicitMutationKeys ?? {}),
        } as Record<string, unknown>);
      const validatedCols = validateKeyValues(schema.schema, mergedCols);
      finalColumns = validatedCols as Columns;
      finalTtl =
        mutation.ttlMs ??
        (parsedCurrent?.expiresAt ? ttlFromExpiry(parsedCurrent.expiresAt) : undefined);
      return {
        value: serializeFast(finalValue as JsonValue),
        columns: validatedCols,
        ttlMs: finalTtl,
      };
    };

    if (schema.updateRecord && !hasBeforeWrite) {
      await schema.updateRecord(key, buildMutation);
    } else {
      const next = buildMutation(await schema.getRecord(key));
      let encoded = next.value;
      let columnsToWrite = next.columns ?? {};
      if (hasBeforeWrite) {
        const before = await host.hooks.run("beforeWrite", {
          namespace: host.namespace,
          key: strKey,
          value: finalValue as JsonValue,
          ttlMs: finalTtl,
        });
        finalValue = before.value as Value;
        finalTtl = before.ttlMs;
        encoded = serializeFast(finalValue as JsonValue);
        // Always re-sync and re-validate after beforeWrite in case the hook mutated `finalValue` in place
        const synced = resolveSchemaKeysForUpdate(
          schema.schema,
          finalValue,
          columnsToWrite,
          lastExplicitKeys,
          lastAutoSync,
        );
        if (synced) {
          columnsToWrite = validateKeyValues(schema.schema, synced);
          finalColumns = columnsToWrite as Columns;
        }
      }
      await schema.setRecord(key, encoded, columnsToWrite, finalTtl);
    }

    await host.emitWriteEffects([{ strKey, cKey, value: finalValue, ttlMs: finalTtl }]);
    return { value: finalValue, columns: finalColumns, keys: finalColumns };
  });
  host.metrics?.recordWrite(performance.now() - start, true, strKey, host.namespace, "updateRecord");
  return outcome;
}

async function mutateExistingRecord<Value>(
  host: TableWriteHost<Value>,
  key: string | number,
  transform: (val: Value, expiresAt?: number) => { next: Value; skip?: boolean },
): Promise<{ changed: boolean; written?: Value; ttlMs?: number; cKey: string }> {
  const strKey = String(key);
  await host.flushPendingBatchIfAny();
  const schema = await host.schemaDriver();
  const cKey = host.cacheKey(strKey, Boolean(schema));
  let changed = false;
  let written: Value | undefined;
  let ttlMs: number | undefined;

  const runMutate = (entry: { value: string; expiresAt?: number } | undefined): UpdateResult => {
    if (!entry) throw MUTATE_SKIP;
    const val = deserialize<Value>(entry.value);
    const res = transform(val, entry.expiresAt);
    if (res.skip) throw MUTATE_SKIP;
    written = res.next;
    ttlMs = ttlFromExpiry(entry.expiresAt);
    changed = true;
    return { value: serializeFast(written as JsonValue), ttlMs };
  };

  try {
    if (schema) {
      if (schema.updateRecord) {
        await schema.updateRecord(key, (rec) => {
          const out = runMutate(rec);
          return { ...out, columns: rec!.columns };
        });
      } else {
        const rec = await schema.getRecord(key);
        const out = runMutate(rec);
        await schema.setRecord(key, out.value, rec!.columns, out.ttlMs);
      }
    } else {
      const driver = await host.getDriver();
      if (driver.update) {
        await driver.update(cKey, runMutate);
      } else {
        const entry = await driver.get(cKey);
        const out = runMutate(entry);
        await driver.set(cKey, out.value, out.ttlMs);
      }
    }
  } catch (err) {
    if (err !== MUTATE_SKIP) throw err;
  }

  return { changed, written, ttlMs, cKey };
}

export async function runDelete<Value>(
  host: TableWriteHost<Value>,
  key: string | number,
  options?: { hard?: boolean },
): Promise<boolean> {
  assertPrimitiveKey(key);
  const start = performance.now();
  const strKey = String(key);

  if (host.softDeleteEnabled && !options?.hard) {
    const updated = await host.runWithActiveUpdateLock(strKey, async () => {
      host.bumpKeyMutation(strKey);
      const deletedAt = Date.now();
      const res = await mutateExistingRecord(host, key, (val) =>
        isSoftDeletedValue(val)
          ? { next: val, skip: true }
          : { next: markSoftDeleted(val, deletedAt) as Value },
      );
      if (res.changed) {
        await host.syncCacheOnWrite(res.cKey, res.written, res.ttlMs);
        await host.invalidateQueryCache();
        host.notifyWatch(strKey, undefined, "delete");
      }
      return res.changed;
    });
    host.metrics?.recordDelete(performance.now() - start, updated, strKey, host.namespace, "delete");
    return updated;
  }

  if (host.hasActiveUpdate(strKey)) await host.awaitActiveUpdatesForKeys([key]);
  if (host.writeBatcher && !host.isInTransaction()) {
    host.bumpKeyMutation(strKey);
    const ok = await host.writeBatcher.enqueueDelete(key);
    if (ok) {
      host.notifyWatch(strKey, undefined, "delete");
    }
    host.metrics?.recordDelete(performance.now() - start, ok, strKey, host.namespace, "delete");
    return ok;
  }

  host.bumpKeyMutation(strKey);
  const schema = await host.schemaDriver();
  const cKey = host.cacheKey(strKey, Boolean(schema));
  await host.syncCacheOnWrite(cKey, undefined);
  const ok = schema ? await schema.delete(key) : await (await host.getDriver()).delete(cKey);
  if (ok) {
    await host.invalidateQueryCache();
    host.notifyWatch(strKey, undefined, "delete");
  }
  host.metrics?.recordDelete(performance.now() - start, ok, strKey, host.namespace, "delete");
  return ok;
}

export async function runRestore<Value>(
  host: TableWriteHost<Value>,
  key: string | number,
): Promise<boolean> {
  assertPrimitiveKey(key);
  const start = performance.now();
  const strKey = String(key);
  const outcome = await host.runWithActiveUpdateLock(strKey, async () => {
    host.bumpKeyMutation(strKey);
    const res = await mutateExistingRecord(host, key, (val) => {
      if (!isSoftDeletedValue(val)) return { next: val, skip: true };
      const restored = unwrapSoftDeleted<Value>(val);
      return restored === undefined ? { next: val, skip: true } : { next: restored };
    });
    if (res.changed) {
      await host.syncCacheOnWrite(res.cKey, res.written, res.ttlMs);
      await host.invalidateQueryCache();
      host.notifyWatch(strKey, res.written, "set");
    }
    return res.changed;
  });
  host.metrics?.recordWrite(performance.now() - start, outcome, strKey, host.namespace, "restore");
  return outcome;
}

export async function runClear<Value>(
  host: TableWriteHost<Value>,
): Promise<void> {
  if (host.hasAnyActiveUpdate()) {
    await host.awaitAllActiveUpdates();
  }
  if (host.writeBatcher && !host.isInTransaction()) await host.writeBatcher.flush();
  host.bumpAllMutations();
  const schema = await host.schemaDriver();
  if (schema) {
    await schema.clear();
    await host.invalidateAllTableCaches(true);
    return;
  }
  await (await host.getDriver()).deleteByPrefix(namespacePrefix(host.scope));
  await host.invalidateAllTableCaches(false);
}

export async function runSetMany<Value>(
  host: TableWriteHost<Value>,
  items: {
    key: string | number;
    value: Value;
    ttlMs?: number;
    keys?: Record<string, unknown>;
    columns?: Record<string, unknown>;
    autoSyncKeys?: boolean;
  }[],
): Promise<void> {
  for (const item of items) assertPrimitiveKey(item.key);
  if (items.length === 0) return;
  const start = performance.now();
  await host.awaitActiveUpdatesForKeys(items.map((i) => i.key));
  await host.flushPendingBatchIfAny();
  for (const item of items) {
    host.bumpKeyMutation(String(item.key));
  }

  const effectiveItems = host.hooks.has("beforeWrite")
    ? await Promise.all(
        items.map(async (item) => {
          const ran = await host.hooks.run("beforeWrite", {
            namespace: host.namespace,
            key: String(item.key),
            value: item.value as JsonValue,
            ttlMs: item.ttlMs,
          });
          return { ...item, value: ran.value as Value, ttlMs: ran.ttlMs };
        }),
      )
    : items;

  const schema = await host.schemaDriver();
  const isSchema = Boolean(schema);
  if (schema) {
    const recordsToSet = effectiveItems.map((item, idx) => {
      const explicitKeys = (item.keys ?? item.columns) as Record<string, unknown> | undefined;
      const resolvedKeys = resolveSchemaKeysForSet(
        schema.schema,
        item.value,
        explicitKeys,
        item.autoSyncKeys !== false,
        items[idx]!.value,
      );
      return {
        key: item.key,
        value: serializeFast(item.value),
        columns: validateKeyValues(schema.schema, resolvedKeys),
        ttlMs: item.ttlMs,
      };
    });
    if (schema.setRecords) {
      await schema.setRecords(recordsToSet);
    } else {
      for (const r of recordsToSet) {
        await schema.setRecord(r.key, r.value, r.columns, r.ttlMs);
      }
    }
  } else {
    const driver = await host.getDriver();
    const entries = effectiveItems.map((item) => ({
      key: toPhysicalKey(host.scope, String(item.key)),
      value: serializeFast(item.value),
      ttlMs: item.ttlMs,
    }));
    if (driver.setMany) {
      await driver.setMany(entries);
    } else {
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
  host.metrics?.recordWrite(performance.now() - start, true, undefined, host.namespace, "setMany");
}

export async function runDeleteMany<Value>(
  host: TableWriteHost<Value>,
  keys: (string | number)[],
): Promise<number> {
  for (const k of keys) assertPrimitiveKey(k);
  if (keys.length === 0) return 0;
  const start = performance.now();
  await host.awaitActiveUpdatesForKeys(keys);
  await host.flushPendingBatchIfAny();

  // Deduplicate keys while preserving first-seen order
  const seenKeys = new Set<string>();
  const uniqueKeys: (string | number)[] = [];
  for (const k of keys) {
    const sk = String(k);
    if (!seenKeys.has(sk)) {
      seenKeys.add(sk);
      uniqueKeys.push(k);
    }
  }

  if (host.softDeleteEnabled) {
    const schema = await host.schemaDriver();
    if (schema && !schema.getRecords) {
      let count = 0;
      for (const key of uniqueKeys) if (await runDelete(host, key)) count++;
      return count;
    }

    const deletedAt = Date.now();
    const strKeys = uniqueKeys.map(String);
    for (const sk of strKeys) host.bumpKeyMutation(sk);

    const isSchema = Boolean(schema);
    const driver = schema ? undefined : await host.getDriver();
    const physicalKeys = isSchema ? [] : strKeys.map((sk) => toPhysicalKey(host.scope, sk));
    const existing = schema
      ? await schema.getRecords!(uniqueKeys)
      : driver!.getMany
        ? await driver!.getMany(physicalKeys)
        : await Promise.all(physicalKeys.map((pk) => driver!.get(pk)));

    const toMark: Array<{
      key: string | number;
      cKey: string;
      strKey: string;
      value: string;
      columns?: Record<string, unknown>;
      ttlMs?: number;
      rawVal: Value;
    }> = [];
    for (let i = 0; i < existing.length; i++) {
      const entry = existing[i];
      if (!entry) continue;
      const val = deserialize<Value>(entry.value);
      if (isSoftDeletedValue(val)) continue;
      const softDeleted = markSoftDeleted(val, deletedAt);
      const strKey = strKeys[i]!;
      toMark.push({
        key: isSchema ? uniqueKeys[i]! : physicalKeys[i]!,
        cKey: isSchema ? host.cacheKey(strKey, true) : physicalKeys[i]!,
        strKey,
        value: serializeFast(softDeleted as JsonValue),
        columns:
          isSchema && "columns" in entry
            ? (entry as { columns: Record<string, unknown> }).columns
            : undefined,
        ttlMs: ttlFromExpiry(entry.expiresAt),
        rawVal: softDeleted as Value,
      });
    }

    if (toMark.length > 0) {
      if (schema) {
        const schemaItems = toMark.map((m) => ({
          key: m.key,
          value: m.value,
          columns: m.columns!,
          ttlMs: m.ttlMs,
        }));
        if (schema.setRecords) await schema.setRecords(schemaItems);
        else {
          for (const item of schemaItems) {
            await schema.setRecord(item.key, item.value, item.columns, item.ttlMs);
          }
        }
      } else {
        const kvItems = toMark.map((m) => ({
          key: String(m.key),
          value: m.value,
          ttlMs: m.ttlMs,
        }));
        if (driver!.setMany) await driver!.setMany(kvItems);
        else {
          for (const item of kvItems) await driver!.set(item.key, item.value, item.ttlMs);
        }
      }
      await host.syncCacheBatch(
        toMark.map((item) => ({ cKey: item.cKey, value: item.rawVal, ttlMs: item.ttlMs })),
      );
      await host.invalidateQueryCache();
      for (const item of toMark) host.notifyWatch(item.strKey, undefined, "delete");
    }

    host.metrics?.recordDelete(
      performance.now() - start,
      toMark.length > 0,
      undefined,
      host.namespace,
      "deleteMany",
    );
    return toMark.length;
  }

  const schema = await host.schemaDriver();
  const strKeys = uniqueKeys.map(String);
  for (const sk of strKeys) host.bumpKeyMutation(sk);
  let count = 0;
  if (schema) {
    if (!schema.deleteRecords) {
      for (const key of uniqueKeys) if (await runDelete(host, key)) count++;
      return count;
    }
    count = await schema.deleteRecords(uniqueKeys);
    await host.syncCacheBatch(
      strKeys.map((sk) => ({ cKey: host.cacheKey(sk, true), value: undefined })),
    );
  } else {
    const driver = await host.getDriver();
    const physicalKeys = strKeys.map((sk) => toPhysicalKey(host.scope, sk));
    count = driver.deleteMany
      ? await driver.deleteMany(physicalKeys)
      : await physicalKeys.reduce(
          async (acc, key) => (await acc) + ((await driver.delete(key)) ? 1 : 0),
          Promise.resolve(0),
        );
    await host.syncCacheBatch(physicalKeys.map((pk) => ({ cKey: pk, value: undefined })));
  }

  if (count > 0) {
    await host.invalidateQueryCache();
    for (const sk of strKeys) host.notifyWatch(sk, undefined, "delete");
  }
  host.metrics?.recordDelete(
    performance.now() - start,
    count > 0,
    undefined,
    host.namespace,
    "deleteMany",
  );
  return count;
}

export async function runDeleteByPrefix<Value>(
  host: TableWriteHost<Value>,
  prefix: string,
): Promise<number> {
  await host.flushPendingBatchIfAny();
  if (await host.schemaDriver()) {
    throw new KvdbError(
      "UNSUPPORTED",
      "Prefix scan operations (deleteByPrefix) are not supported on physical schema tables; use find() instead.",
    );
  }
  if (host.softDeleteEnabled) {
    const live = await host.getByPrefix(prefix);
    return live.length === 0 ? 0 : runDeleteMany(host, live.map((item) => item.key));
  }
  const driver = await host.getDriver();
  host.bumpAllMutations();
  const physicalPrefix = toPhysicalPrefix(host.scope, prefix);
  const count = await driver.deleteByPrefix(physicalPrefix);
  if (count > 0) {
    if (host.cache) await host.cache.deleteByPrefix(physicalPrefix);
    await host.invalidateQueryCache();
  }
  return count;
}

export async function runGetOrSet<Value, Columns extends Record<string, unknown>>(
  host: TableWriteHost<Value>,
  key: string | number,
  factory: () => Value | Promise<Value>,
  options: SetOptions<Columns> = {},
): Promise<Value> {
  assertPrimitiveKey(key);
  const existing = await host.get(key, { skipCache: options.skipCache });
  if (existing !== undefined) {
    return existing;
  }

  const strKey = String(key);
  const inFlight = host.inFlightGetOrSet.get(strKey);
  if (inFlight) {
    return inFlight;
  }

  const task = (async (): Promise<Value> => {
    const doubleChecked = await host.get(key, { skipCache: options.skipCache });
    if (doubleChecked !== undefined) {
      return doubleChecked;
    }
    const produced = await factory();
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
        if (curr !== undefined) {
          throw SET_IF_ABSENT_EXISTS;
        }
        return value;
      },
      { ...options, upsert: true },
    );
    return { inserted: true, value: written };
  } catch (err) {
    if (err === SET_IF_ABSENT_EXISTS) {
      return { inserted: false };
    }
    throw err;
  }
}

export async function runInsert<Value, Columns extends Record<string, unknown>>(
  host: TableWriteHost<Value>,
  value: Value,
  options: InsertOptions<Columns> = {},
): Promise<{ key: string | number; value: Value; columns: Partial<Columns> }> {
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
  const explicitKeys = (options.keys ?? options.columns) as Record<string, unknown> | undefined;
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

  return { key: targetKey, value: outcome.value as Value, columns: precomputedCols };
}
