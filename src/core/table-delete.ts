// Table deletion, restore, clear, and batch-delete helpers extracted from `table-write.ts`.
// No runtime imports from `table.ts`, `table-read.ts`, or `table-write.ts` — only `import type`.

import { performance } from "node:perf_hooks";
import type { UpdateResult } from "../drivers/types.js";
import type { JsonValue } from "../types/json.js";
import { namespacePrefix, toPhysicalKey, toPhysicalPrefix } from "./key.js";
import { KvdbError } from "./errors.js";
import { deserialize, serializeFast } from "./serializer.js";
import { isSoftDeletedValue, markSoftDeleted, unwrapSoftDeleted } from "./soft-delete.js";
import { assertPrimitiveKey, ttlFromExpiry } from "./table-mutations.js";
import type { TableWriteHost } from "./table-write.js";

const MUTATE_SKIP = Symbol("kvdb.table.mutateSkip");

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
    host.metrics?.recordDelete(performance.now() - start, true, strKey, host.namespace, "delete");
    return updated;
  }

  // Sync fast-path: atomic in single-threaded JS when no active per-key lock or backpressure flush is needed.
  if (
    host.writeBatcher &&
    host.writeBatcher.pendingCount < host.writeBatcher.maxBufferSize &&
    !host.isInTransaction() &&
    !host.hasActiveUpdate(strKey)
  ) {
    host.bumpKeyMutation(strKey);
    const ok = await host.writeBatcher.enqueueDelete(key);
    if (ok) host.notifyWatch(strKey, undefined, "delete");
    host.metrics?.recordDelete(performance.now() - start, true, strKey, host.namespace, "delete");
    return ok;
  }

  // For auto-batched deletes, hold the per-key lock only through enqueue (NOT while awaiting
  // the batch flush timer) so concurrent same-key ops coalesce and RYW reads do not stall.
  const outcome = await host.runWithActiveUpdateLock(
    strKey,
    async (): Promise<{ deleted?: boolean; flush?: Promise<boolean> }> => {
      if (host.writeBatcher && !host.isInTransaction()) {
        host.bumpKeyMutation(strKey);
        return { flush: host.writeBatcher.enqueueDelete(key) };
      }

      host.bumpKeyMutation(strKey);
      const schema = await host.schemaDriver();
      const cKey = host.cacheKey(strKey, Boolean(schema));
      await host.syncCacheOnWrite(cKey, undefined);
      const deleted = schema
        ? await schema.delete(key)
        : await (await host.getDriver()).delete(cKey);
      if (deleted) {
        await host.invalidateQueryCache();
        host.notifyWatch(strKey, undefined, "delete");
      }
      return { deleted };
    },
  );
  const ok = outcome.flush
    ? await outcome.flush.then((deleted) => {
        if (deleted) host.notifyWatch(strKey, undefined, "delete");
        return deleted;
      })
    : Boolean(outcome.deleted);

  host.metrics?.recordDelete(performance.now() - start, true, strKey, host.namespace, "delete");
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
  host.metrics?.recordWrite(performance.now() - start, true, strKey, host.namespace, "restore");
  return outcome;
}

export async function runClear<Value>(host: TableWriteHost<Value>): Promise<void> {
  if (host.hasAnyActiveUpdate()) {
    await host.awaitAllActiveUpdates();
  }
  if (host.writeBatcher && !host.isInTransaction()) await host.writeBatcher.flush();
  if (!host.isInTransaction()) host.bumpAllMutations();
  const schema = await host.schemaDriver();
  if (schema) {
    await schema.clear();
    await host.invalidateAllTableCaches(true);
    return;
  }
  await (await host.getDriver()).deleteByPrefix(namespacePrefix(host.scope));
  await host.invalidateAllTableCaches(false);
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

    const strKeys = uniqueKeys.map(String);
    const markedCount = await host.runWithActiveUpdateLocks(strKeys, async () => {
      await host.flushPendingBatchIfAny();
      const deletedAt = Date.now();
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

      return toMark.length;
    });

    host.metrics?.recordDelete(
      performance.now() - start,
      true,
      undefined,
      host.namespace,
      "deleteMany",
    );
    return markedCount;
  }

  const schema = await host.schemaDriver();
  const strKeys = uniqueKeys.map(String);
  const watchActive = Boolean(host.hasActivePubSub?.());

  if (schema && !schema.deleteRecords) {
    let count = 0;
    for (const key of uniqueKeys) if (await runDelete(host, key)) count++;
    return count;
  }

  const count = await host.runWithActiveUpdateLocks(strKeys, async () => {
    await host.flushPendingBatchIfAny();
    for (const sk of strKeys) host.bumpKeyMutation(sk);
    let deletedCount = 0;
    let notifiedStrKeys: string[] | undefined;

    if (schema) {
      if (watchActive && schema.getExistingKeys) {
        const existing = await schema.getExistingKeys(uniqueKeys);
        const existingStr = new Set(Array.from(existing, String));
        notifiedStrKeys = strKeys.filter((sk) => existingStr.has(sk));
      }
      deletedCount = await schema.deleteRecords!(uniqueKeys);
      await host.syncCacheBatch(
        strKeys.map((sk) => ({ cKey: host.cacheKey(sk, true), value: undefined })),
      );
    } else {
      const driver = await host.getDriver();
      const physicalKeys = strKeys.map((sk) => toPhysicalKey(host.scope, sk));
      if (driver.deleteMany) {
        if (watchActive && driver.getExistingKeys) {
          const existing = await driver.getExistingKeys(physicalKeys);
          notifiedStrKeys = strKeys.filter((_, i) => existing.has(physicalKeys[i]!));
        }
        deletedCount = await driver.deleteMany(physicalKeys);
      } else {
        notifiedStrKeys = [];
        for (let i = 0; i < physicalKeys.length; i++) {
          if (await driver.delete(physicalKeys[i]!)) {
            deletedCount++;
            notifiedStrKeys.push(strKeys[i]!);
          }
        }
      }
      await host.syncCacheBatch(physicalKeys.map((pk) => ({ cKey: pk, value: undefined })));
    }

    if (deletedCount > 0) {
      await host.invalidateQueryCache();
      for (const sk of notifiedStrKeys ?? strKeys) host.notifyWatch(sk, undefined, "delete");
    }
    return deletedCount;
  });
  host.metrics?.recordDelete(
    performance.now() - start,
    true,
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
  if (!host.isInTransaction()) host.bumpAllMutations();
  const physicalPrefix = toPhysicalPrefix(host.scope, prefix);
  const count = await driver.deleteByPrefix(physicalPrefix);
  if (count > 0) {
    await host.invalidateCachePrefix(physicalPrefix);
    await host.invalidateQueryCache();
  }
  return count;
}
