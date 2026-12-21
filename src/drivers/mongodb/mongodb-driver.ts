// MongoDB driver — native mongodb driver backend (docs/ARCHITECTURE.md §3).
//
// Each entry is one document: { _id: <physical key>, value: <canonical JSON
// text>, doc: <parsed value>, expiresAt }. `value` is returned verbatim for
// exact round-trips; `doc` is the queryable copy that Mongo filters operate on.
//
// MongoDB pools connections internally (KD-6: managesOwnPool = true) — we do not
// add a pool. Expiry is enforced in queries for behavioral parity with the SQL
// backends (rather than a native TTL index, which would only purge lazily).
// mongodb is an optional peer dependency, imported lazily in connect().

import { AsyncLocalStorage } from "node:async_hooks";
import type { MongoClient, Db, Collection, ClientSession, UpdateFilter } from "mongodb";
import type {
  Driver,
  DriverFactory,
  DriverCapabilities,
  ProviderName,
  UpdateMutator,
  SchemaTableDriver,
} from "../types.js";
import type { KVEntry, RawEntry } from "../../cache/types.js";
import type { QueryNode, FindOptions } from "../../query/ast.js";
import { compileMongoFilter, compileMongoSort, escapeMongoRegex } from "./compiler.js";
import { parsePath } from "../../query/parser.js";
import { buildMongoDocProjection } from "../../query/projection.js";
import { expiresAtFromTtl, isImmediateExpiryTtl } from "../../core/expiry.js";
import { deserialize, serializeFast } from "../../core/serializer.js";
import { KvdbConfigError, KvdbConnectionError } from "../../core/errors.js";
import { assertPrimitiveKey } from "../../core/table-mutations.js";
import type {
  TableSchema,
  MultiKeySchema,
} from "../../core/table-schema.js";
import {
  normalizeTableSchema,
  validateMultiKeySchema,
  schemasEqual,
} from "../../core/table-schema.js";
import { safeIndexName, schemaTableName } from "../shared/schema-helpers.js";
import {
  MongoSchemaTable,
  buildMongoUniquePartialFilter,
  createMongoIndexSafe,
  mongoErrorCode,
  type SchemaDocument,
} from "./mongo-schema-table.js";

const PROVIDER: ProviderName = "mongodb";

/** Retry budget for the optimistic-concurrency update loop before giving up. */
const MAX_UPDATE_ATTEMPTS = 256;

const CAPABILITIES: DriverCapabilities = {
  nativeTtl: false,
  jsonQuery: "mongo",
  managesOwnPool: true,
  supportsTransactions: true,
  supportsPrefixScan: true,
};

interface KvDocument {
  _id: string;
  value: string;
  doc: unknown;
  expiresAt: number | null;
  _v?: number;
}

export interface MongoDriverOptions {
  /** MongoDB connection string. */
  url: string;
  /** Database name. Defaults to the database in the connection string. */
  database?: string;
  /** Collection name. Defaults to "kvdb_kv". */
  collection?: string;
  /**
   * JSON value paths to index when connecting (e.g. ["profile.age"]).
   * Default: none — only the `_id` index Mongo creates automatically exists.
   */
  indexes?: string[];
  /** Optional mongodb MongoClient options (maxPoolSize, minPoolSize, connectTimeoutMS, etc.). */
  clientOptions?: Record<string, unknown>;
}

export class MongoDriverFactory implements DriverFactory {
  readonly provider = PROVIDER;
  readonly capabilities = CAPABILITIES;

  constructor(private readonly options: MongoDriverOptions) {
    if (!options.url) throw new KvdbConfigError("MongoDB driver requires a `url`.");
  }

  async connect(): Promise<Driver> {
    let MongoClientCtor: typeof MongoClient;
    try {
      MongoClientCtor = (await import("mongodb")).MongoClient;
    } catch (cause) {
      throw new KvdbConnectionError(
        'The "mongodb" package is required for the MongoDB driver. Install it with `pnpm add mongodb`.',
        { cause },
      );
    }
    const client = new MongoClientCtor(this.options.url, this.options.clientOptions);
    await client.connect();
    try {
      const db = this.options.database ? client.db(this.options.database) : client.db();
      const collection = db.collection<KvDocument>(this.options.collection ?? "kvdb_kv");
      await collection.createIndex({ expiresAt: 1 });
      const driver = new MongoDriver(client, db, collection);
      for (const path of this.options.indexes ?? []) await driver.ensureIndex(path);
      return driver;
    } catch (err) {
      await client.close().catch(() => {});
      throw err;
    }
  }
}

export class MongoDriver implements Driver {
  readonly provider = PROVIDER;
  readonly capabilities = CAPABILITIES;
  private readonly txContext = new AsyncLocalStorage<ClientSession>();

  constructor(
    private readonly client: MongoClient,
    private readonly db: Db,
    private readonly collection: Collection<KvDocument>,
  ) {}

  private sessionOpts(): { session: ClientSession } | undefined {
    const session = this.txContext.getStore();
    return session ? { session } : undefined;
  }

  async transaction<T>(fn: () => Promise<T>): Promise<T> {
    if (this.txContext.getStore()) {
      return fn();
    }
    const session = this.client.startSession();
    try {
      return await session.withTransaction(async () => {
        return this.txContext.run(session, fn);
      });
    } finally {
      await session.endSession();
    }
  }

  /** Filter fragment that excludes expired documents. */
  private liveFilter(now: number): Record<string, unknown> {
    return { $or: [{ expiresAt: null }, { expiresAt: { $gt: now } }] };
  }

  async get(key: string): Promise<RawEntry | undefined> {
    assertPrimitiveKey(key);
    const sOpts = this.sessionOpts();
    const doc = sOpts
      ? await this.collection.findOne({ _id: key }, sOpts)
      : await this.collection.findOne({ _id: key });
    if (doc === null) return undefined;
    const expiresAt = doc.expiresAt ?? undefined;
    const now = Date.now();
    if (expiresAt !== undefined && expiresAt <= now) {
      const delFilter = { _id: key, expiresAt: { $ne: null, $lte: now } };
      if (sOpts) await this.collection.deleteOne(delFilter, sOpts);
      else await this.collection.deleteOne(delFilter);
      return undefined;
    }
    return { value: doc.value, expiresAt };
  }

  async set(key: string, value: string, ttlMs?: number): Promise<void> {
    assertPrimitiveKey(key);
    if (ttlMs !== undefined && (Number.isNaN(ttlMs) || ttlMs <= 0)) {
      await this.delete(key);
      return;
    }
    const sOpts = this.sessionOpts();
    await this.collection.updateOne(
      { _id: key },
      {
        $set: {
          value,
          doc: deserialize(value),
          expiresAt: expiresAtFromTtl(ttlMs, Date.now()) ?? null,
        },
        $inc: { _v: 1 },
      },
      sOpts ? { upsert: true, ...sOpts } : { upsert: true },
    );
  }

  async delete(key: string): Promise<boolean> {
    assertPrimitiveKey(key);
    const sOpts = this.sessionOpts();
    return (
      sOpts
        ? await this.collection.deleteOne({ _id: key }, sOpts)
        : await this.collection.deleteOne({ _id: key })
    ).deletedCount > 0;
  }

  async update(key: string, mutate: UpdateMutator): Promise<void> {
    assertPrimitiveKey(key);
    const sOpts = this.sessionOpts();
    for (let attempt = 0; attempt < MAX_UPDATE_ATTEMPTS; attempt++) {
      const now = Date.now();
      const doc = sOpts
        ? await this.collection.findOne({ _id: key }, sOpts)
        : await this.collection.findOne({ _id: key });
      let current: RawEntry | undefined;
      if (doc !== null) {
        const expiresAt = doc.expiresAt ?? undefined;
        if (expiresAt === undefined || expiresAt > now) {
          current = { value: doc.value, expiresAt };
        }
      }
      const next = mutate(current);
      if (isImmediateExpiryTtl(next.ttlMs)) {
        if (doc === null) return;
        const delFilter: Record<string, unknown> = {
          _id: key,
          value: doc.value,
          expiresAt: doc.expiresAt ?? null,
          _v: doc._v !== undefined ? doc._v : { $exists: false },
        };
        const delResult = sOpts
          ? await this.collection.deleteOne(delFilter, sOpts)
          : await this.collection.deleteOne(delFilter);
        if (delResult.deletedCount === 1) return;
        if (sOpts) {
          throw new KvdbConnectionError(
            `update("${key}") encountered write conflict inside transaction`,
            { detailCode: "WRITE_CONTENTION" },
          );
        }
        continue;
      }
      const set = {
        value: next.value,
        doc: deserialize(next.value),
        expiresAt: expiresAtFromTtl(next.ttlMs, now) ?? null,
      };
      if (doc === null) {
        if (typeof (this.collection as { insertOne?: unknown }).insertOne === "function") {
          try {
            const payload = { _id: key, ...set, _v: 1 } as KvDocument;
            if (sOpts) await this.collection.insertOne(payload, sOpts);
            else await this.collection.insertOne(payload);
            return;
          } catch (err: unknown) {
            if ((err as { code?: unknown } | null)?.code === 11000 && !sOpts) {
              continue; // Lost insert race; retry CAS loop against inserted document
            }
            throw err;
          }
        }
        const upsertUpdate: UpdateFilter<KvDocument> = { $set: set, $inc: { _v: 1 } };
        await this.collection.updateOne(
          { _id: key },
          upsertUpdate,
          sOpts ? { upsert: true, ...sOpts } : { upsert: true },
        );
        return;
      }
      const casFilter: Record<string, unknown> = {
        _id: key,
        value: doc.value,
        expiresAt: doc.expiresAt ?? null,
      };
      if (doc._v !== undefined) {
        casFilter._v = doc._v;
      } else {
        casFilter._v = { $exists: false };
      }
      const casUpdate: UpdateFilter<KvDocument> = { $set: set, $inc: { _v: 1 } };
      const result = sOpts
        ? await this.collection.updateOne(casFilter, casUpdate, sOpts)
        : await this.collection.updateOne(casFilter, casUpdate);
      if (result.matchedCount === 1) return;
      if (sOpts) {
        throw new KvdbConnectionError(
          `update("${key}") encountered write conflict inside transaction`,
          { detailCode: "WRITE_CONTENTION" },
        );
      }
      // Lost the race: the row changed under us. Loop and merge against the new value.
    }
    throw new KvdbConnectionError(
      `update("${key}") exceeded ${MAX_UPDATE_ATTEMPTS} attempts under write contention`,
      { detailCode: "WRITE_CONTENTION" },
    );
  }

  async has(key: string): Promise<boolean> {
    return (await this.get(key)) !== undefined;
  }

  async clear(): Promise<void> {
    const sOpts = this.sessionOpts();
    if (sOpts) await this.collection.deleteMany({}, sOpts);
    else await this.collection.deleteMany({});
  }

  async getMany(keys: string[]): Promise<(RawEntry | undefined)[]> {
    if (keys.length === 0) return [];
    for (const k of keys) assertPrimitiveKey(k);
    const now = Date.now();
    const sOpts = this.sessionOpts();
    const docs = await (
      sOpts
        ? this.collection.find({ _id: { $in: keys } }, sOpts)
        : this.collection.find({ _id: { $in: keys } })
    ).toArray();
    const byKey = new Map<string, RawEntry>();
    for (const doc of docs) {
      const expiresAt = doc.expiresAt ?? undefined;
      if (expiresAt !== undefined && expiresAt <= now) continue;
      byKey.set(doc._id, { value: doc.value, expiresAt });
    }
    return keys.map((key) => byKey.get(key));
  }

  async setMany(entries: KVEntry[]): Promise<void> {
    if (entries.length === 0) return;
    const now = Date.now();
    const sOpts = this.sessionOpts();
    const ops = entries.map((entry) => {
      if (entry.ttlMs !== undefined && (Number.isNaN(entry.ttlMs) || entry.ttlMs <= 0)) {
        return {
          deleteOne: {
            filter: { _id: entry.key },
          },
        };
      }
      return {
        updateOne: {
          filter: { _id: entry.key },
          update: {
            $set: {
              value: entry.value,
              doc: deserialize(entry.value),
              expiresAt: expiresAtFromTtl(entry.ttlMs, now) ?? null,
            },
            $inc: { _v: 1 },
          },
          upsert: true,
        },
      };
    });
    if (sOpts) await this.collection.bulkWrite(ops, sOpts);
    else await this.collection.bulkWrite(ops);
  }

  async deleteMany(keys: string[]): Promise<number> {
    if (keys.length === 0) return 0;
    for (const k of keys) assertPrimitiveKey(k);
    const sOpts = this.sessionOpts();
    return (
      sOpts
        ? await this.collection.deleteMany({ _id: { $in: keys } }, sOpts)
        : await this.collection.deleteMany({ _id: { $in: keys } })
    ).deletedCount;
  }

  async *iterator(prefix?: string): AsyncGenerator<[string, RawEntry]> {
    const now = Date.now();
    const filter: Record<string, unknown> = { ...this.liveFilter(now) };
    if (prefix !== undefined) filter._id = { $regex: `^${escapeMongoRegex(prefix)}` };
    const sOpts = this.sessionOpts();
    const cursor = sOpts ? this.collection.find(filter, sOpts) : this.collection.find(filter);
    for await (const doc of cursor) {
      yield [doc._id, { value: doc.value, expiresAt: doc.expiresAt ?? undefined }];
    }
  }

  async getByPrefix(prefix: string): Promise<KVEntry[]> {
    const sOpts = this.sessionOpts();
    const filter = { _id: { $regex: `^${escapeMongoRegex(prefix)}` }, ...this.liveFilter(Date.now()) };
    const docs = await (sOpts ? this.collection.find(filter, sOpts) : this.collection.find(filter)).toArray();
    return docs.map((doc) => ({ key: doc._id, value: doc.value }));
  }

  async deleteByPrefix(prefix: string): Promise<number> {
    const sOpts = this.sessionOpts();
    const filter = { _id: { $regex: `^${escapeMongoRegex(prefix)}` } };
    return (
      await (sOpts ? this.collection.deleteMany(filter, sOpts) : this.collection.deleteMany(filter))
    ).deletedCount;
  }

  async find(where: QueryNode, options: FindOptions = {}, keyPrefix?: string): Promise<KVEntry[]> {
    const out: KVEntry[] = [];
    for await (const entry of this.findCursor(where, options, keyPrefix)) {
      out.push(entry);
    }
    return out;
  }

  async *findCursor(
    where: QueryNode,
    options: FindOptions = {},
    keyPrefix?: string,
  ): AsyncGenerator<KVEntry> {
    if (options.limit === 0) return;
    const conditions: Record<string, unknown>[] = [
      this.liveFilter(Date.now()),
      compileMongoFilter(where),
    ];
    if (keyPrefix) conditions.push({ _id: { $regex: `^${escapeMongoRegex(keyPrefix)}` } });
    const filter = { $and: conditions };
    const sOpts = this.sessionOpts();
    const docProjection = buildMongoDocProjection(options.select);
    const baseProj = docProjection
      ? {
          ...docProjection,
          value: {
            $cond: {
              if: { $eq: [{ $type: "$doc" }, "object"] },
              then: "$$REMOVE",
              else: "$value",
            },
          },
        }
      : { value: 1 };
    let cursor = this.collection.find(
      filter,
      sOpts ? { projection: baseProj, ...sOpts } : { projection: baseProj },
    );
    if (options.sort && options.sort.length > 0) cursor = cursor.sort(compileMongoSort(options.sort));
    if (options.offset !== undefined) cursor = cursor.skip(options.offset);
    if (options.limit !== undefined) cursor = cursor.limit(options.limit);
    const mapDoc = (doc: KvDocument): KVEntry => ({
      key: doc._id,
      value: docProjection
        ? doc.value !== undefined
          ? doc.value
          : doc.doc !== undefined
            ? serializeFast(doc.doc)
            : "{}"
        : doc.value,
    });
    try {
      if (typeof (cursor as { [Symbol.asyncIterator]?: unknown })[Symbol.asyncIterator] === "function") {
        for await (const doc of cursor) {
          yield mapDoc(doc);
        }
      } else {
        const docs = await cursor.toArray();
        for (const doc of docs) {
          yield mapDoc(doc);
        }
      }
    } finally {
      await cursor.close().catch(() => {});
    }
  }

  async count(where: QueryNode, keyPrefix?: string): Promise<number> {
    const conditions: Record<string, unknown>[] = [
      this.liveFilter(Date.now()),
      compileMongoFilter(where),
    ];
    if (keyPrefix) conditions.push({ _id: { $regex: `^${escapeMongoRegex(keyPrefix)}` } });
    const sOpts = this.sessionOpts();
    return sOpts
      ? this.collection.countDocuments({ $and: conditions }, sOpts)
      : this.collection.countDocuments({ $and: conditions });
  }

  async ensureIndex(jsonPath: string): Promise<void> {
    const path = parsePath(jsonPath);
    const normalized = path.segments
      .map((seg) => ("index" in seg ? String(seg.index) : seg.key))
      .join(".");
    await this.collection.createIndex({ [`doc.${normalized}`]: 1 });
  }

  async purgeExpired(): Promise<number> {
    const now = Date.now();
    let total = (
      await this.collection.deleteMany({
        expiresAt: { $ne: null, $lte: now },
      })
    ).deletedCount;

    try {
      const registry = this.db.collection<{ _id: string; schema_json: string }>(
        "kvdb_schema_registry",
      );
      const allSchemas = await registry.find({}).toArray();
      for (const s of allSchemas) {
        try {
          const coll = this.db.collection(schemaTableName(s._id));
          const res = await coll.deleteMany({
            expiresAt: { $ne: null, $lte: now },
          });
          total += res.deletedCount;
        } catch (err) {
          if (!isNamespaceNotFoundError(err)) throw err;
        }
      }
    } catch (err) {
      if (!isNamespaceNotFoundError(err)) throw err;
    }

    return total;
  }

  raw(): Db {
    return this.db;
  }

  async openSchemaTable<Columns extends Record<string, unknown>>(
    name: string,
    schema?: TableSchema<Columns> | MultiKeySchema<Columns>,
  ): Promise<SchemaTableDriver<unknown, Columns> | undefined> {
    const registry = this.db.collection<{ _id: string; schema_json: string }>("kvdb_schema_registry");
    const existing = await registry.findOne({ _id: name });
    if (existing && schema && !schemasEqual(JSON.parse(existing.schema_json) as TableSchema, schema)) {
      throw new KvdbConfigError(`Schema conflict for table ${name}`);
    }
    const resolved = (schema ?? (existing ? JSON.parse(existing.schema_json) : undefined)) as TableSchema<Columns> | undefined;
    if (!resolved) return undefined;
    validateMultiKeySchema(resolved);
    const norm = normalizeTableSchema(resolved);
    const collName = schemaTableName(name);
    const collection = this.db.collection<SchemaDocument>(collName);

    let resolvedSchema: TableSchema<Columns> = resolved;
    if (!existing) {
      const convergeFromRegistry = async (): Promise<TableSchema<Columns> | null> => {
        const latest = await registry.findOne({ _id: name });
        if (!latest) return null;
        const latestSchema = JSON.parse(latest.schema_json) as TableSchema<Columns>;
        if (schema && !schemasEqual(latestSchema, schema)) {
          throw new KvdbConfigError(`Schema conflict for table ${name}`);
        }
        return latestSchema;
      };

      const runIndexSafe = async (
        spec: Record<string, 1 | -1>,
        options: { name: string; unique?: boolean; partialFilterExpression?: Record<string, unknown> },
      ): Promise<boolean> => {
        try {
          await createMongoIndexSafe(collection, spec, options);
          return true;
        } catch (err: unknown) {
          const code = mongoErrorCode(err);
          if (code === 85 || code === 86) {
            const converged = await convergeFromRegistry();
            if (converged) {
              resolvedSchema = converged;
              return false;
            }
          }
          throw err;
        }
      };

      // Create indexes before registering so a failing index leaves no half-initialized entry.
      let shouldRegister = true;
      for (const [column, definition] of Object.entries(norm.keys)) {
        if (definition.index && shouldRegister) {
          const idxOpts = typeof definition.index === "object" ? definition.index : {};
          const idxName = safeIndexName(idxOpts.name ?? `${collName}_${column}_idx`);
          const partialFilterExpression = idxOpts.unique
            ? buildMongoUniquePartialFilter([column], norm.keys, norm.primaryKey.name)
            : undefined;
          shouldRegister = await runIndexSafe(
            { [column]: 1 },
            {
              unique: Boolean(idxOpts.unique),
              name: idxName,
              ...(partialFilterExpression ? { partialFilterExpression } : {}),
            },
          );
        }
      }

      for (const index of norm.indexes) {
        if (!shouldRegister) break;
        const idxName = safeIndexName(index.name ?? `${collName}_${index.keys.join("_")}_idx`);
        const indexSpec = Object.fromEntries(index.keys.map((k) => [k, 1 as const]));
        const partialFilterExpression = index.unique
          ? buildMongoUniquePartialFilter(index.keys, norm.keys, norm.primaryKey.name)
          : undefined;
        shouldRegister = await runIndexSafe(indexSpec, {
          unique: Boolean(index.unique),
          name: idxName,
          ...(partialFilterExpression ? { partialFilterExpression } : {}),
        });
      }

      if (shouldRegister) {
        shouldRegister = await runIndexSafe(
          { expiresAt: 1 },
          { name: safeIndexName(`${collName}_expiresAt_idx`) },
        );
      }

      if (shouldRegister) {
        try {
          await registry.updateOne(
            { _id: name },
            { $setOnInsert: { schema_json: JSON.stringify(resolvedSchema) } },
            { upsert: true },
          );
        } catch (err: unknown) {
          if (mongoErrorCode(err) !== 11000) throw err;
        }
        const afterInsert = await registry.findOne({ _id: name });
        if (afterInsert) {
          const registeredSchema = JSON.parse(afterInsert.schema_json) as TableSchema<Columns>;
          if (schema && !schemasEqual(registeredSchema, schema)) {
            throw new KvdbConfigError(`Schema conflict for table ${name}`);
          }
          resolvedSchema = registeredSchema;
        }
      }
    }

    return new MongoSchemaTable(collection, registry, collName, name, resolvedSchema, this.txContext);
  }

  async dropSchemaTable(name: string): Promise<boolean> {
    const collName = schemaTableName(name);
    let droppedCollection = false;
    try {
      droppedCollection = await this.db.collection(collName).drop();
    } catch (err) {
      if (!isNamespaceNotFoundError(err)) throw err;
    }
    let registryDeleted = false;
    try {
      const registry = this.db.collection<{ _id: string; schema_json: string }>("kvdb_schema_registry");
      const res = await registry.deleteOne({ _id: name });
      registryDeleted = res.deletedCount > 0;
    } catch (err) {
      if (!isNamespaceNotFoundError(err)) throw err;
    }
    return droppedCollection || registryDeleted;
  }

  async close(): Promise<void> {
    await this.client.close();
  }
}

function isNamespaceNotFoundError(err: unknown): boolean {
  if (!err || typeof err !== "object") return false;
  const e = err as { code?: unknown; codeName?: unknown };
  return e.code === 26 || e.codeName === "NamespaceNotFound";
}
