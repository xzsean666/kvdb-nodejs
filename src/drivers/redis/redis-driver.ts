// Redis driver implementation based on ioredis.
//
// Provides high-performance in-memory KV storage, native TTL expiration,
// prefix scanning with SCAN, optimistic concurrency via atomic Lua CAS scripts,
// and AST-level JSON querying.

import type { Redis } from "ioredis";
import type {
  Driver,
  DriverFactory,
  DriverCapabilities,
  ProviderName,
  UpdateMutator,
} from "../types.js";
import type { KVEntry, RawEntry } from "../../cache/types.js";
import type { QueryNode, FindOptions } from "../../query/ast.js";
import { evaluateQuery, sortDocuments } from "../../query/evaluator.js";
import { parseSelectPaths, projectValue } from "../../query/projection.js";
import { deserialize, serializeFast } from "../../core/serializer.js";
import { KvdbConfigError, KvdbConnectionError, KvdbRateLimitError } from "../../core/errors.js";

const MAX_UPDATE_ATTEMPTS = 50;
const PROVIDER: ProviderName = "redis";
const REDIS_CAPABILITIES: DriverCapabilities = {
  nativeTtl: true,
  jsonQuery: "none",
  managesOwnPool: true,
  supportsTransactions: false,
  supportsPrefixScan: true,
};

const GET_WITH_PTTL_LUA = `
local val = redis.call('GET', KEYS[1])
if val == false then
  return { false, -2 }
end
local pttl = redis.call('PTTL', KEYS[1])
return { val, pttl }
`;

function escapeRedisGlob(value: string): string {
  return value.replace(/[\\*?\[\]]/g, "\\$&");
}

const CAS_UPDATE_LUA = `
local current = redis.call('GET', KEYS[1])
local expectNil = ARGV[4] == '1'
if expectNil then
  if current ~= false then
    local pttl = redis.call('PTTL', KEYS[1])
    return { 0, 0, current, tostring(pttl) }
  end
elseif current == false or current ~= ARGV[1] then
  local isNil = current == false and 1 or 0
  local pttl = current == false and -2 or redis.call('PTTL', KEYS[1])
  return { 0, isNil, current or '', tostring(pttl) }
end
local ttl = tonumber(ARGV[3])
if ttl and ttl >= 0 then
  if ttl == 0 then
    redis.call('DEL', KEYS[1])
  else
    redis.call('SET', KEYS[1], ARGV[2], 'PX', ttl)
  end
else
  redis.call('SET', KEYS[1], ARGV[2])
end
return { 1, 0, '', '0' }
`;

const ACQUIRE_LOCK_WITH_FENCE_LUA = `
local ok = redis.call('SET', KEYS[1], ARGV[1], 'PX', tonumber(ARGV[2]), 'NX')
if not ok then
  return 0
end
local fence = redis.call('INCR', KEYS[2])
local retention = tonumber(ARGV[3])
if retention and retention > 0 then
  redis.call('PEXPIRE', KEYS[2], retention)
end
return fence
`;

const EXTEND_LOCK_LUA = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
end
return 0
`;

const RELEASE_LOCK_LUA = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`;

const RATE_LIMIT_SLIDING_LUA = `
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
local prev = tonumber(redis.call('GET', KEYS[2]) or '0')
local tokens = tonumber(ARGV[1])
local windowMs = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local elapsed = tonumber(ARGV[4])
local ttlMs = tonumber(ARGV[5])
local weight = math.max(0, 1 - (elapsed / windowMs))
local currentBefore = prev * weight + cur
local estimated = currentBefore + tokens
if estimated <= limit then
  redis.call('SET', KEYS[1], tostring(cur + tokens), 'PX', ttlMs)
  return { 1, estimated }
end
return { 0, currentBefore }
`;

export interface RedisDriverOptions {
  /** Redis connection URL (e.g., "redis://127.0.0.1:6379" or "redis://localhost:6379/1"). */
  url?: string;
  /** An existing ioredis Redis instance. If provided, `url` is ignored. */
  client?: Redis;
  /** Optional key prefix for all keys managed by this driver instance. */
  keyPrefix?: string;
  /** Optional ioredis options (connectTimeout, retryStrategy, maxRetriesPerRequest, etc.). */
  redisOptions?: Record<string, unknown>;
  /**
   * If true, allows clear() to execute FLUSHDB when keyPrefix is empty.
   * Default: false (protects shared Redis instances from accidental total wipe).
   */
  allowFlushDbWithoutPrefix?: boolean;
}

type RedisConstructor = new (url: string, options?: Record<string, unknown>) => Redis;

let ioredisConstructor: RedisConstructor | undefined;

async function loadRedisClass(): Promise<RedisConstructor> {
  if (!ioredisConstructor) {
    try {
      const mod = await import("ioredis");
      ioredisConstructor = (mod.default || mod) as unknown as RedisConstructor;
    } catch {
      throw new KvdbConfigError(
        "The 'ioredis' package is required to use the Redis driver. Install it with: pnpm add ioredis",
      );
    }
  }
  return ioredisConstructor;
}

export class RedisDriverFactory implements DriverFactory {
  readonly provider: ProviderName = PROVIDER;
  readonly capabilities: DriverCapabilities = REDIS_CAPABILITIES;

  constructor(private readonly options: RedisDriverOptions = {}) {}

  async connect(): Promise<Driver> {
    let client = this.options.client;
    let ownsClient = false;
    if (!client) {
      const RedisClass = await loadRedisClass();
      const instance = new RedisClass(this.options.url ?? "redis://127.0.0.1:6379", {
        lazyConnect: true,
        maxRetriesPerRequest: 3,
        enableOfflineQueue: false,
        ...this.options.redisOptions,
      });
      instance.on("error", () => {
        // Suppress unhandled error event on Redis client
      });
      try {
        await instance.connect();
      } catch (err) {
        instance.disconnect();
        throw err;
      }
      client = instance;
      ownsClient = true;
    }
    return new RedisDriver(
      client,
      this.options.keyPrefix ?? "",
      ownsClient,
      this.options.allowFlushDbWithoutPrefix ?? false,
    );
  }
}

export class RedisDriver implements Driver {
  readonly provider: ProviderName = PROVIDER;
  readonly capabilities: DriverCapabilities = REDIS_CAPABILITIES;

  private closed = false;
  private subClient: Redis | undefined;
  private subConnectPromise: Promise<Redis> | undefined;
  private readonly subChannels = new Map<string, Set<{ fn: (message: string) => void }>>();
  private readonly subPending = new Map<string, Promise<void>>();

  constructor(
    private readonly client: Redis,
    private readonly prefix: string,
    private readonly ownsClient: boolean = false,
    private readonly allowFlushDbWithoutPrefix: boolean = false,
  ) {}

  private fullKey(key: string): string {
    return this.prefix ? `${this.prefix}${key}` : key;
  }

  private stripKey(fullKey: string): string {
    if (this.prefix && fullKey.startsWith(this.prefix)) {
      return fullKey.slice(this.prefix.length);
    }
    return fullKey;
  }

  async get(key: string): Promise<RawEntry | undefined> {
    const p = this.fullKey(key);
    const [raw, pttl] = (await this.client.eval(GET_WITH_PTTL_LUA, 1, p)) as [string | null | false, number];
    if (raw === null || raw === false) return undefined;
    const ttlNum = Number(pttl);
    return {
      value: raw,
      expiresAt: ttlNum > 0 ? Date.now() + ttlNum : undefined,
    };
  }

  async set(key: string, value: string, ttlMs?: number): Promise<void> {
    const p = this.fullKey(key);
    if (typeof ttlMs === "number") {
      if (Number.isNaN(ttlMs) || ttlMs <= 0) {
        await this.client.del(p);
      } else if (Number.isFinite(ttlMs)) {
        await this.client.set(p, value, "PX", Math.max(1, Math.floor(ttlMs)));
      } else {
        await this.client.set(p, value);
      }
    } else {
      await this.client.set(p, value);
    }
  }

  async delete(key: string): Promise<boolean> {
    const p = this.fullKey(key);
    const deleted = await this.client.del(p);
    return deleted > 0;
  }

  async has(key: string): Promise<boolean> {
    const p = this.fullKey(key);
    const count = await this.client.exists(p);
    return count > 0;
  }

  async clear(): Promise<void> {
    if (!this.prefix) {
      if (!this.allowFlushDbWithoutPrefix) {
        throw new KvdbConfigError(
          "Refusing to clear Redis without a keyPrefix; set allowFlushDbWithoutPrefix: true to allow FLUSHDB.",
        );
      }
      await this.client.flushdb();
    } else {
      await this.deleteByPrefix("");
    }
  }

  private async readKeysWithTtl(physicalKeys: string[]): Promise<(RawEntry | undefined)[]> {
    if (physicalKeys.length === 0) return [];
    const CHUNK_SIZE = 500;
    const out: (RawEntry | undefined)[] = [];
    for (let i = 0; i < physicalKeys.length; i += CHUNK_SIZE) {
      const chunk = physicalKeys.slice(i, i + CHUNK_SIZE);
      const pipe = this.client.pipeline() as unknown as {
        mget?: (keys: string[]) => unknown;
        pttl: (key: string) => unknown;
        exec: () => Promise<[Error | null, unknown][] | null>;
      };
      let values: (string | null)[];
      let pttlOffset = 0;
      let results: [Error | null, unknown][] | null;

      if (typeof pipe.mget === "function") {
        pipe.mget(chunk);
        for (const k of chunk) pipe.pttl(k);
        results = await pipe.exec();
        const mgetEntry = results?.[0];
        if (mgetEntry?.[0]) throw mgetEntry[0];
        values = (mgetEntry?.[1] as (string | null)[] | undefined) ?? [];
        pttlOffset = 1;
      } else {
        values = await this.client.mget(chunk);
        for (const k of chunk) pipe.pttl(k);
        results = await pipe.exec();
      }
      const chunkNow = Date.now();

      for (let j = 0; j < chunk.length; j++) {
        const val = values[j];
        if (val === null || val === undefined) {
          out.push(undefined);
          continue;
        }
        const pttlEntry = results?.[j + pttlOffset];
        if (pttlEntry?.[0]) throw pttlEntry[0];
        const pttl = pttlEntry ? Number(pttlEntry[1]) : -2;
        if (pttl === -2) {
          // Key expired or was deleted between MGET and PTTL.
          out.push(undefined);
          continue;
        }
        out.push({
          value: val,
          expiresAt: pttl > 0 ? chunkNow + pttl : undefined,
        });
      }
    }
    return out;
  }

  async getMany(keys: string[]): Promise<(RawEntry | undefined)[]> {
    if (keys.length === 0) return [];
    return this.readKeysWithTtl(keys.map((k) => this.fullKey(k)));
  }

  async setMany(entries: KVEntry[]): Promise<void> {
    if (entries.length === 0) return;
    const CHUNK_SIZE = 500;
    for (let i = 0; i < entries.length; i += CHUNK_SIZE) {
      const chunk = entries.slice(i, i + CHUNK_SIZE);
      const pipeline = this.client.pipeline();
      for (const entry of chunk) {
        const p = this.fullKey(entry.key);
        if (typeof entry.ttlMs === "number") {
          if (Number.isNaN(entry.ttlMs) || entry.ttlMs <= 0) {
            pipeline.del(p);
          } else if (Number.isFinite(entry.ttlMs)) {
            pipeline.set(p, entry.value, "PX", Math.max(1, Math.floor(entry.ttlMs)));
          } else {
            pipeline.set(p, entry.value);
          }
        } else {
          pipeline.set(p, entry.value);
        }
      }
      const results = await pipeline.exec();
      if (results) {
        for (const [err] of results) {
          if (err) throw err;
        }
      }
    }
  }

  async deleteMany(keys: string[]): Promise<number> {
    if (keys.length === 0) return 0;
    const fullKeys = keys.map((k) => this.fullKey(k));
    const CHUNK_SIZE = 500;
    let deleted = 0;
    for (let i = 0; i < fullKeys.length; i += CHUNK_SIZE) {
      const chunk = fullKeys.slice(i, i + CHUNK_SIZE);
      deleted += await this.client.del(chunk);
    }
    return deleted;
  }

  private async *scanKeyBatches(pattern: string, dedupe = true): AsyncGenerator<string[]> {
    const seen = dedupe ? new Set<string>() : undefined;
    let cursor = "0";
    do {
      const [nextCursor, batch] = await this.client.scan(cursor, "MATCH", pattern, "COUNT", 250);
      cursor = nextCursor;
      if (batch.length > 0) {
        if (seen) {
          const uniqueBatch: string[] = [];
          for (const key of batch) {
            if (!seen.has(key)) {
              seen.add(key);
              uniqueBatch.push(key);
            }
          }
          if (uniqueBatch.length > 0) {
            yield uniqueBatch;
          }
        } else {
          yield batch;
        }
      }
    } while (cursor !== "0");
  }

  async *iterator(prefix?: string): AsyncGenerator<[string, RawEntry]> {
    const pattern = prefix !== undefined
      ? `${escapeRedisGlob(this.fullKey(prefix))}*`
      : `${escapeRedisGlob(this.prefix)}*`;
    for await (const batch of this.scanKeyBatches(pattern, true)) {
      const entries = await this.readKeysWithTtl(batch);
      for (let i = 0; i < batch.length; i++) {
        const k = batch[i];
        const entry = entries[i];
        if (k !== undefined && entry !== undefined) {
          yield [this.stripKey(k), entry];
        }
      }
    }
  }

  async getByPrefix(prefix: string): Promise<KVEntry[]> {
    const pattern = `${escapeRedisGlob(this.fullKey(prefix))}*`;
    const result: KVEntry[] = [];
    for await (const batch of this.scanKeyBatches(pattern, true)) {
      const values = await this.client.mget(batch);
      for (let j = 0; j < batch.length; j++) {
        const k = batch[j];
        const v = values[j];
        if (k !== undefined && v !== null && v !== undefined) {
          result.push({
            key: this.stripKey(k),
            value: v,
          });
        }
      }
    }
    return result;
  }

  async deleteByPrefix(prefix: string): Promise<number> {
    const pattern = `${escapeRedisGlob(this.fullKey(prefix))}*`;
    let deleted = 0;
    const CHUNK_SIZE = 500;
    for await (const batch of this.scanKeyBatches(pattern, false)) {
      for (let i = 0; i < batch.length; i += CHUNK_SIZE) {
        const chunk = batch.slice(i, i + CHUNK_SIZE);
        deleted += await this.client.del(...chunk);
      }
    }
    return deleted;
  }

  async *findCursor(
    where: QueryNode,
    options: FindOptions = {},
    keyPrefix?: string,
  ): AsyncGenerator<KVEntry> {
    if (options.limit !== undefined && options.limit <= 0) {
      return;
    }
    const pattern = keyPrefix
      ? `${escapeRedisGlob(this.fullKey(keyPrefix))}*`
      : `${escapeRedisGlob(this.prefix)}*`;
    const selectPaths = parseSelectPaths(options.select);

    // When sort is absent, stream directly per SCAN batch and stop as soon as limit is reached
    if (!options.sort || options.sort.length === 0) {
      let skipped = 0;
      let yielded = 0;
      const offset = options.offset ?? 0;
      const limit = options.limit ?? Infinity;

      for await (const batch of this.scanKeyBatches(pattern, true)) {
        const values = await this.client.mget(batch);
        for (let j = 0; j < batch.length; j++) {
          const k = batch[j];
          const v = values[j];
          if (k === undefined || v === null || v === undefined) continue;
          let doc: unknown;
          try {
            doc = deserialize(v);
          } catch {
            // Skip non-JSON values
            continue;
          }
          if (!evaluateQuery(where, doc)) continue;
          if (skipped < offset) {
            skipped++;
            continue;
          }
          yield {
            key: this.stripKey(k),
            value: selectPaths ? serializeFast(projectValue(doc, selectPaths)) : v,
          };
          yielded++;
          if (yielded >= limit) return;
        }
      }
      return;
    }

    const candidates: Array<{ key: string; value: string; doc: unknown }> = [];
    for await (const batch of this.scanKeyBatches(pattern, true)) {
      const values = await this.client.mget(batch);
      for (let j = 0; j < batch.length; j++) {
        const k = batch[j];
        const v = values[j];
        if (k === undefined || v === null || v === undefined) continue;
        let doc: unknown;
        try {
          doc = deserialize(v);
        } catch {
          // Skip non-JSON values
          continue;
        }
        if (evaluateQuery(where, doc)) {
          candidates.push({ key: this.stripKey(k), value: v, doc });
        }
      }
    }

    const sorted = sortDocuments(
      candidates.map((item) => ({ key: item.key, raw: item.value, value: item.doc })),
      options.sort,
    );
    const start = options.offset ?? 0;
    const end = options.limit !== undefined ? start + options.limit : sorted.length;
    for (const item of sorted.slice(start, end)) {
      yield {
        key: item.key,
        value: selectPaths ? serializeFast(projectValue(item.value, selectPaths)) : item.raw,
      };
    }
  }

  async find(
    where: QueryNode,
    options: FindOptions = {},
    keyPrefix?: string,
  ): Promise<KVEntry[]> {
    const out: KVEntry[] = [];
    for await (const entry of this.findCursor(where, options, keyPrefix)) {
      out.push(entry);
    }
    return out;
  }

  async count(where: QueryNode, keyPrefix?: string): Promise<number> {
    const pattern = keyPrefix
      ? `${escapeRedisGlob(this.fullKey(keyPrefix))}*`
      : `${escapeRedisGlob(this.prefix)}*`;
    let total = 0;
    for await (const batch of this.scanKeyBatches(pattern, true)) {
      const values = await this.client.mget(batch);
      for (let j = 0; j < batch.length; j++) {
        const v = values[j];
        if (v === null || v === undefined) continue;
        let doc: unknown;
        try {
          doc = deserialize(v);
        } catch {
          // Skip non-JSON
          continue;
        }
        if (evaluateQuery(where, doc)) total++;
      }
    }
    return total;
  }

  async update(key: string, mutate: UpdateMutator): Promise<void> {
    const p = this.fullKey(key);
    let expectedRaw: string | null = null;
    let expectedTtl: number = -1;

    // Initial atomic read of value + remaining TTL
    const [initVal, initPttl] = (await this.client.eval(GET_WITH_PTTL_LUA, 1, p)) as [string | null | false, number];
    expectedRaw = initVal === false ? null : initVal;
    expectedTtl = Number(initPttl);

    for (let attempt = 0; attempt < MAX_UPDATE_ATTEMPTS; attempt++) {
      let current: RawEntry | undefined;
      if (expectedRaw !== null) {
        current = {
          value: expectedRaw,
          expiresAt: expectedTtl > 0 ? Date.now() + expectedTtl : undefined,
        };
      }

      // Compute mutation in Node.js
      const next = mutate(current);

      const expectedArg = expectedRaw ?? "";
      const expectNilArg = expectedRaw === null ? "1" : "0";
      let ttlArg = -1;
      if (typeof next.ttlMs === "number") {
        if (Number.isNaN(next.ttlMs) || next.ttlMs <= 0) {
          ttlArg = 0;
        } else if (Number.isFinite(next.ttlMs)) {
          ttlArg = Math.max(1, Math.floor(next.ttlMs));
        }
      }

      const [success, isNil, actualVal, actualPttl] = (await this.client.eval(
        CAS_UPDATE_LUA,
        1,
        p,
        expectedArg,
        next.value,
        String(ttlArg),
        expectNilArg,
      )) as [number, number, string, string];

      if (success === 1) {
        return;
      }

      // CAS conflict: update expected and retry immediately
      expectedRaw = Number(isNil) === 1 ? null : actualVal;
      expectedTtl = Number(actualPttl);
    }

    throw new KvdbConnectionError(
      `update("${key}") exceeded ${MAX_UPDATE_ATTEMPTS} attempts under write contention`,
      { detailCode: "WRITE_CONTENTION" },
    );
  }

  async ensureIndex(_jsonPath: string): Promise<void> {
    // Redis has no native secondary expression indexing; query evaluator handles searches in-memory.
  }

  async purgeExpired(): Promise<number> {
    // Redis cleans expired keys automatically.
    return 0;
  }

  async nativeAcquireLock(key: string, token: string, ttlMs: number): Promise<boolean> {
    if (!Number.isFinite(ttlMs) || ttlMs <= 0) return false;
    const p = this.fullKey(key);
    const ttl = Math.max(1, Math.floor(ttlMs));
    const res = await this.client.set(p, token, "PX", ttl, "NX");
    return res === "OK";
  }

  async nativeAcquireLockWithFence(
    key: string,
    token: string,
    ttlMs: number,
    fenceRetentionMs = 86_400_000,
  ): Promise<number | null> {
    if (!Number.isFinite(ttlMs) || ttlMs <= 0) return null;
    const p = this.fullKey(key);
    const fenceKey = `${p}:__fence`;
    const ttl = Math.max(1, Math.floor(ttlMs));
    const retention = Number.isFinite(fenceRetentionMs) && fenceRetentionMs > 0
      ? Math.max(ttl * 2, Math.floor(fenceRetentionMs))
      : Math.max(ttl * 2, 86_400_000);
    const res = await this.client.eval(
      ACQUIRE_LOCK_WITH_FENCE_LUA,
      2,
      p,
      fenceKey,
      token,
      String(ttl),
      String(retention),
    );
    const fence = Number(res);
    return fence > 0 ? fence : null;
  }

  async nativeExtendLock(key: string, token: string, ttlMs: number): Promise<boolean> {
    if (!Number.isFinite(ttlMs) || ttlMs <= 0) return false;
    const p = this.fullKey(key);
    const ttl = Math.max(1, Math.floor(ttlMs));
    const res = await this.client.eval(EXTEND_LOCK_LUA, 1, p, token, String(ttl));
    return Number(res) === 1;
  }

  async nativeReleaseLock(key: string, token: string): Promise<boolean> {
    const p = this.fullKey(key);
    const res = await this.client.eval(RELEASE_LOCK_LUA, 1, p, token);
    return Number(res) === 1;
  }

  async nativeRateLimitConsume(
    curKey: string,
    prevKey: string,
    tokens: number,
    windowMs: number,
    limit: number,
    elapsedMs: number,
  ): Promise<{ allowed: boolean; current: number }> {
    if (!Number.isFinite(windowMs) || windowMs <= 0) {
      throw new KvdbRateLimitError("nativeRateLimitConsume windowMs must be a positive finite number");
    }
    if (!Number.isFinite(limit) || limit <= 0) {
      throw new KvdbRateLimitError("nativeRateLimitConsume limit must be a positive finite number");
    }
    if (!Number.isFinite(tokens) || tokens <= 0) {
      throw new KvdbRateLimitError("nativeRateLimitConsume tokens must be a positive finite number");
    }
    if (!Number.isFinite(elapsedMs) || elapsedMs < 0) {
      throw new KvdbRateLimitError("nativeRateLimitConsume elapsedMs must be a non-negative finite number");
    }
    const cKey = this.fullKey(curKey);
    const pKey = this.fullKey(prevKey);
    const ttlMs = Math.max(1, Math.floor(windowMs * 2));
    const res = (await this.client.eval(
      RATE_LIMIT_SLIDING_LUA,
      2,
      cKey,
      pKey,
      String(tokens),
      String(windowMs),
      String(limit),
      String(elapsedMs),
      String(ttlMs),
    )) as [number, number];
    return {
      allowed: Number(res[0]) === 1,
      current: Number(res[1]),
    };
  }

  private async ensureSubClient(): Promise<Redis> {
    if (this.closed) {
      throw new KvdbConnectionError("RedisDriver is closed");
    }
    if (this.subClient) return this.subClient;
    if (!this.subConnectPromise) {
      this.subConnectPromise = (async () => {
        const sub = this.client.duplicate({
          enableOfflineQueue: true,
        });
        sub.on("error", () => {
          // Suppress unhandled error event on subscriber client
        });
        sub.on("message", (channel: string, message: string) => {
          const handlers = this.subChannels.get(channel);
          if (!handlers || handlers.size === 0) return;
          for (const h of [...handlers]) {
            try {
              h.fn(message);
            } catch {
              // Isolate subscriber errors
            }
          }
        });
        if (sub.status === "wait") {
          await sub.connect();
        }
        if (this.closed) {
          await sub.quit().catch(() => {
            sub.disconnect();
          });
          throw new KvdbConnectionError("RedisDriver closed while establishing subscriber client");
        }
        this.subClient = sub;
        return sub;
      })().catch((err) => {
        this.subConnectPromise = undefined;
        throw err;
      });
    }
    return this.subConnectPromise;
  }

  async nativePublish(channel: string, message: string): Promise<number> {
    const fullChan = this.fullKey(`__pubsub:${channel}`);
    return this.client.publish(fullChan, message);
  }

  async nativeSubscribe(
    channel: string,
    onMessage: (message: string) => void,
  ): Promise<() => Promise<void>> {
    if (this.closed) {
      throw new KvdbConnectionError("RedisDriver is closed");
    }
    const fullChan = this.fullKey(`__pubsub:${channel}`);
    const sub = await this.ensureSubClient();
    if (this.closed) {
      throw new KvdbConnectionError("RedisDriver is closed");
    }
    const entry = { fn: onMessage };
    let handlers = this.subChannels.get(fullChan);
    const isFirst = !handlers || handlers.size === 0;
    if (!handlers) {
      handlers = new Set();
      this.subChannels.set(fullChan, handlers);
    }
    handlers.add(entry);

    let subscribePromise = this.subPending.get(fullChan);
    if (isFirst && !subscribePromise) {
      subscribePromise = sub
        .subscribe(fullChan)
        .then(() => undefined)
        .finally(() => {
          if (this.subPending.get(fullChan) === subscribePromise) {
            this.subPending.delete(fullChan);
          }
        });
      this.subPending.set(fullChan, subscribePromise);
    }

    if (subscribePromise) {
      try {
        await subscribePromise;
      } catch (err) {
        const current = this.subChannels.get(fullChan);
        if (current) {
          current.delete(entry);
          if (current.size === 0) {
            this.subChannels.delete(fullChan);
          }
        }
        throw err;
      }
    }

    if (this.closed) {
      const current = this.subChannels.get(fullChan);
      if (current) {
        current.delete(entry);
        if (current.size === 0) {
          this.subChannels.delete(fullChan);
        }
      }
      throw new KvdbConnectionError("RedisDriver is closed");
    }

    return async () => {
      const current = this.subChannels.get(fullChan);
      if (!current) return;
      current.delete(entry);
      if (current.size === 0) {
        this.subChannels.delete(fullChan);
        await this.subClient?.unsubscribe(fullChan).catch(() => {});
      }
    };
  }

  raw(): Redis {
    return this.client;
  }

  async close(): Promise<void> {
    this.closed = true;
    this.subChannels.clear();
    this.subPending.clear();
    if (this.subConnectPromise && !this.subClient) {
      await this.subConnectPromise.catch(() => undefined);
    }
    if (this.subClient) {
      const sub = this.subClient;
      this.subClient = undefined;
      this.subConnectPromise = undefined;
      await sub.quit().catch(() => {
        sub.disconnect();
      });
    }
    if (this.ownsClient) {
      await this.client.quit().catch(() => {
        this.client.disconnect();
      });
    }
  }
}
