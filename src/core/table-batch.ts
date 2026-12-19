// Table micro-batch flushing and RYW (read-your-writes) overlay helpers.

import type { Cache } from "../cache/cache.js";
import type { Driver, SchemaTableDriver } from "../drivers/types.js";
import type { HookRuntime } from "../plugins/runtime.js";
import type { JsonValue } from "../types/json.js";
import type { KeyScope } from "./key.js";
import { toPhysicalKey } from "./key.js";
import { serializeFast } from "./serializer.js";
import { resolveSchemaKeysForSet, validateKeyValues } from "./table-schema.js";
import type { BatchFlushPayload, BatchFlushResult, BatchSetItem, WriteBatcher } from "./batcher.js";
import type { AutoBatchOptions } from "./batcher.js";
import { isImmediateExpiryTtl } from "./expiry.js";
import { safeClone } from "./table-mutations.js";

export interface BatchContext<Value> {
  scope: KeyScope;
  namespace: string;
  cache?: Cache;
  hooks: HookRuntime;
  writeBatcher?: WriteBatcher<Value>;
  autoBatchOptions?: AutoBatchOptions;
  cacheKey: (key: string, isSchema: boolean) => string;
  getDriver: () => Promise<Driver>;
  getSchemaDriver: () => Promise<SchemaTableDriver | undefined>;
  invalidateQueryCache: () => Promise<void>;
}

export function readBatchOverlay<Value>(
  writeBatcher: WriteBatcher<Value> | undefined,
  inTransaction: boolean,
  key: string | number,
): { handled: boolean; value?: Value } {
  if (!writeBatcher || inTransaction) return { handled: false };
  const entry = writeBatcher.getPending(key) ?? writeBatcher.getInFlight(key);
  if (!entry) return { handled: false };
  if (entry.type === "set" && entry.item) {
    const isExpired =
      entry.item.ttlMs !== undefined &&
      (isImmediateExpiryTtl(entry.item.ttlMs) ||
        Date.now() - (entry.item.enqueuedAt ?? 0) >= entry.item.ttlMs);
    if (!isExpired) {
      return { handled: true, value: safeClone(entry.item.value as Value) };
    }
  }
  return { handled: true, value: undefined };
}

function remainingBatchTtl<Value>(item: BatchSetItem<Value>): number | undefined {
  if (item.ttlMs === undefined) return undefined;
  return item.ttlMs - (Date.now() - (item.enqueuedAt ?? Date.now()));
}

async function emitAfterWriteBatch<Value>(
  ctx: BatchContext<Value>,
  sets: readonly BatchSetItem<Value>[],
): Promise<void> {
  if (!ctx.hooks.has("afterWrite")) return;
  for (const item of sets) {
    await ctx.hooks.run("afterWrite", {
      namespace: ctx.namespace,
      key: String(item.key),
      value: item.value as JsonValue,
      ttlMs: item.ttlMs,
    });
  }
}

async function syncBatchCacheSets<Value>(
  ctx: BatchContext<Value>,
  sets: readonly BatchSetItem<Value>[],
  isSchema: boolean,
): Promise<void> {
  if (!ctx.cache) return;
  const entries: { key: string; value: Value; ttlMs?: number }[] = [];
  const expiredKeys: string[] = [];
  for (const item of sets) {
    if (ctx.writeBatcher?.hasPending(item.key)) continue;
    const ttlMs = remainingBatchTtl(item);
    if (isImmediateExpiryTtl(ttlMs)) {
      expiredKeys.push(ctx.cacheKey(String(item.key), isSchema));
      continue;
    }
    if (item.skipCache) continue;
    entries.push({
      key: ctx.cacheKey(String(item.key), isSchema),
      value: item.value,
      ttlMs,
    });
  }
  if (entries.length > 0) await ctx.cache.setMany(entries);
  if (expiredKeys.length > 0) await ctx.cache.deleteMany(expiredKeys);
}

async function syncBatchCacheDeletes<Value>(
  ctx: BatchContext<Value>,
  keys: readonly (string | number)[],
  isSchema: boolean,
): Promise<void> {
  if (!ctx.cache || keys.length === 0) return;
  const keysToDelete = ctx.writeBatcher
    ? keys.filter((key) => !ctx.writeBatcher!.hasPending(key))
    : keys;
  if (keysToDelete.length === 0) return;
  await ctx.cache.deleteMany(keysToDelete.map((key) => ctx.cacheKey(String(key), isSchema)));
}

export async function flushTableBatch<Value>(
  ctx: BatchContext<Value>,
  payload: BatchFlushPayload<Value>,
): Promise<BatchFlushResult> {
  const schema = await ctx.getSchemaDriver();
  const isSequential =
    ctx.autoBatchOptions?.coalesce === false && Boolean(payload.operations?.length);
  const deletedKeys = new Set<string | number>();

  if (isSequential) {
    const driver = schema ? undefined : await ctx.getDriver();
    const deletedOpIndices = new Set<number>();
    for (let i = 0; i < payload.operations.length; i++) {
      const op = payload.operations[i]!;
      const cKey = ctx.cacheKey(String(op.key), Boolean(schema));
      if (op.type === "set" && op.item) {
        const ttlMs = remainingBatchTtl(op.item);
        const raw = op.item.encodedValue ?? serializeFast(op.item.value as JsonValue);
        if (schema) {
          const cols =
            op.item.validatedColumns ??
            validateKeyValues(
              schema.schema,
              resolveSchemaKeysForSet(
                schema.schema,
                op.item.value,
                op.item.keys,
                op.item.autoSyncKeys !== false,
              ),
            );
          await schema.setRecord(op.item.key, raw, cols, ttlMs);
        } else {
          await driver!.set(cKey, raw, ttlMs);
        }
        if (ctx.cache && !ctx.writeBatcher?.hasPending(op.key)) {
          if (isImmediateExpiryTtl(ttlMs)) {
            await ctx.cache.delete(cKey);
          } else if (!op.item.skipCache) {
            await ctx.cache.set(cKey, op.item.value, ttlMs);
          }
        }
        await emitAfterWriteBatch(ctx, [op.item]);
      } else if (op.type === "delete") {
        const ok = schema ? await schema.delete(op.key) : await driver!.delete(cKey);
        if (ok) {
          deletedKeys.add(op.key);
          deletedOpIndices.add(i);
        }
        if (ctx.cache && !ctx.writeBatcher?.hasPending(op.key)) {
          await ctx.cache.delete(cKey);
        }
      }
    }
    await ctx.invalidateQueryCache();
    return { deletedKeys, deletedOpIndices };
  }

  if (schema) {
    if (payload.sets.length > 0) {
      const recordsToSet = payload.sets.map((item) => {
        const columns =
          item.validatedColumns ??
          validateKeyValues(
            schema.schema,
            resolveSchemaKeysForSet(
              schema.schema,
              item.value,
              item.keys,
              item.autoSyncKeys !== false,
            ),
          );
        return {
          key: item.key,
          value: item.encodedValue ?? serializeFast(item.value as JsonValue),
          columns,
          ttlMs: remainingBatchTtl(item),
        };
      });
      if (schema.setRecords && payload.sqlAggregation) {
        await schema.setRecords(recordsToSet);
      } else {
        for (const r of recordsToSet) {
          await schema.setRecord(r.key, r.value, r.columns, r.ttlMs);
        }
      }
      await syncBatchCacheSets(ctx, payload.sets, true);
      await emitAfterWriteBatch(ctx, payload.sets);
    }
    if (payload.deletes.length > 0) {
      if (payload.deletes.length > 1 && schema.deleteRecords && schema.getExistingKeys) {
        const existing = await schema.getExistingKeys([...payload.deletes]);
        await schema.deleteRecords([...payload.deletes]);
        for (const key of payload.deletes) {
          if (existing.has(key)) deletedKeys.add(key);
        }
      } else if (payload.deletes.length > 1 && schema.deleteRecords && schema.getRecords) {
        const existing = await schema.getRecords([...payload.deletes]);
        await schema.deleteRecords([...payload.deletes]);
        for (let i = 0; i < existing.length; i++) {
          if (existing[i] !== undefined) deletedKeys.add(payload.deletes[i]!);
        }
      } else {
        for (const key of payload.deletes) {
          if (await schema.delete(key)) deletedKeys.add(key);
        }
      }
      await syncBatchCacheDeletes(ctx, payload.deletes, true);
    }
  } else {
    const driver = await ctx.getDriver();
    if (payload.sets.length > 0) {
      const entries = payload.sets.map((item) => ({
        key: toPhysicalKey(ctx.scope, String(item.key)),
        value: item.encodedValue ?? serializeFast(item.value as JsonValue),
        ttlMs: remainingBatchTtl(item),
      }));
      if (driver.setMany && payload.sqlAggregation) {
        await driver.setMany(entries);
      } else {
        for (const entry of entries) {
          await driver.set(entry.key, entry.value, entry.ttlMs);
        }
      }
      await syncBatchCacheSets(ctx, payload.sets, false);
      await emitAfterWriteBatch(ctx, payload.sets);
    }
    if (payload.deletes.length > 0) {
      const physicalKeys = payload.deletes.map((k) => toPhysicalKey(ctx.scope, String(k)));
      if (payload.deletes.length > 1 && driver.deleteMany && driver.getExistingKeys) {
        const existing = await driver.getExistingKeys(physicalKeys);
        await driver.deleteMany(physicalKeys);
        for (let i = 0; i < physicalKeys.length; i++) {
          if (existing.has(physicalKeys[i]!)) deletedKeys.add(payload.deletes[i]!);
        }
      } else if (payload.deletes.length > 1 && driver.deleteMany && driver.getMany) {
        const existing = await driver.getMany(physicalKeys);
        await driver.deleteMany(physicalKeys);
        for (let i = 0; i < existing.length; i++) {
          if (existing[i] !== undefined) deletedKeys.add(payload.deletes[i]!);
        }
      } else {
        for (let i = 0; i < physicalKeys.length; i++) {
          if (await driver.delete(physicalKeys[i]!)) deletedKeys.add(payload.deletes[i]!);
        }
      }
      await syncBatchCacheDeletes(ctx, payload.deletes, false);
    }
  }

  await ctx.invalidateQueryCache();
  return { deletedKeys };
}
