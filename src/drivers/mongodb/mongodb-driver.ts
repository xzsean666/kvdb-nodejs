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
import type { MongoClient, Db, Collection, ClientSession } from "mongodb";
import type {
  Driver,
  DriverFactory,
  DriverCapabilities,
  ProviderName,
  UpdateMutator,
  UpdateResult,
  SchemaTableDriver,
} from "../types.js";
import type { KVEntry, RawEntry } from "../../cache/types.js";
import type { QueryNode, FindOptions } from "../../query/ast.js";
import { compileMongoFilter, compileMongoSort } from "./compiler.js";
import { parsePath } from "../../query/parser.js";
import { buildMongoDocProjection } from "../../query/projection.js";
import { expiresAtFromTtl } from "../../core/expiry.js";
import { deserialize, serializeFast } from "../../core/serializer.js";
import { KvdbConfigError, KvdbConnectionError, KvdbQueryError } from "../../core/errors.js";
import type {
  TableSchema,
  MultiKeySchema,
  KeyDefinition,
  TableIndexDefinition,
  MultiKeyIndexDefinition,
} from "../../core/table-schema.js";
import {
  normalizeTableSchema,
  validateMultiKeySchema,
  evolveSchemaAddKey,
  evolveSchemaAddIndex,
  schemasEqual,
} from "../../core/table-schema.js";
import { schemaTableName } from "../shared/schema-helpers.js";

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
}

interface SchemaDocument {
  _id: string | number;
  value: string;
  doc: unknown;
  expiresAt: number | null;
  createdAt: number;
  updatedAt: number;
  _v?: number;
  [key: string]: unknown;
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
    const db = this.options.database ? client.db(this.options.database) : client.db();
    const collection = db.collection<KvDocument>(this.options.collection ?? "kvdb_kv");
    await collection.createIndex({ expiresAt: 1 });
    const driver = new MongoDriver(client, db, collection);
    for (const path of this.options.indexes ?? []) await driver.ensureIndex(path);
    return driver;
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
    if (expiresAt !== undefined && expiresAt <= Date.now()) {
      await this.delete(key);
      return undefined;
    }
    return { value: doc.value, expiresAt };
  }

  async set(key: string, value: string, ttlMs?: number): Promise<void> {
    assertPrimitiveKey(key);
    const sOpts = this.sessionOpts();
    await this.collection.updateOne(
      { _id: key },
      {
        $set: {
          value,
          doc: deserialize(value),
          expiresAt: expiresAtFromTtl(ttlMs, Date.now()) ?? null,
        },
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
      const set = {
        value: next.value,
        doc: deserialize(next.value),
        expiresAt: expiresAtFromTtl(next.ttlMs, now) ?? null,
      };
      if (doc === null) {
        if (typeof (this.collection as any).insertOne === "function") {
          try {
            if (sOpts) await this.collection.insertOne({ _id: key, ...set } as KvDocument, sOpts);
            else await this.collection.insertOne({ _id: key, ...set } as KvDocument);
            return;
          } catch (err: any) {
            if (err?.code === 11000) {
              continue; // Lost insert race; retry CAS loop against inserted document
            }
            throw err;
          }
        }
        await this.collection.updateOne(
          { _id: key },
          { $set: set },
          sOpts ? { upsert: true, ...sOpts } : { upsert: true },
        );
        return;
      }
      const result = sOpts
        ? await this.collection.updateOne(
            { _id: key, value: doc.value, expiresAt: doc.expiresAt ?? null },
            { $set: set },
            sOpts,
          )
        : await this.collection.updateOne(
            { _id: key, value: doc.value, expiresAt: doc.expiresAt ?? null },
            { $set: set },
          );
      if (result.matchedCount === 1) return;
      // Lost the race: the row changed under us. Loop and merge against the new value.
    }
    throw new KvdbConnectionError(
      `update("${key}") exceeded ${MAX_UPDATE_ATTEMPTS} attempts under write contention`,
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
    const ops = entries.map((entry) => ({
      updateOne: {
        filter: { _id: entry.key },
        update: {
          $set: {
            value: entry.value,
            doc: deserialize(entry.value),
            expiresAt: expiresAtFromTtl(entry.ttlMs, now) ?? null,
          },
        },
        upsert: true,
      },
    }));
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
    if (prefix !== undefined) filter._id = { $regex: `^${escapeRegex(prefix)}` };
    const sOpts = this.sessionOpts();
    const cursor = sOpts ? this.collection.find(filter, sOpts) : this.collection.find(filter);
    for await (const doc of cursor) {
      yield [doc._id, { value: doc.value, expiresAt: doc.expiresAt ?? undefined }];
    }
  }

  async getByPrefix(prefix: string): Promise<KVEntry[]> {
    const sOpts = this.sessionOpts();
    const filter = { _id: { $regex: `^${escapeRegex(prefix)}` }, ...this.liveFilter(Date.now()) };
    const docs = await (sOpts ? this.collection.find(filter, sOpts) : this.collection.find(filter)).toArray();
    return docs.map((doc) => ({ key: doc._id, value: doc.value }));
  }

  async deleteByPrefix(prefix: string): Promise<number> {
    const sOpts = this.sessionOpts();
    const filter = { _id: { $regex: `^${escapeRegex(prefix)}` } };
    return (
      await (sOpts ? this.collection.deleteMany(filter, sOpts) : this.collection.deleteMany(filter))
    ).deletedCount;
  }

  async find(where: QueryNode, options: FindOptions = {}, keyPrefix?: string): Promise<KVEntry[]> {
    const conditions: Record<string, unknown>[] = [
      this.liveFilter(Date.now()),
      compileMongoFilter(where),
    ];
    if (keyPrefix) conditions.push({ _id: { $regex: `^${escapeRegex(keyPrefix)}` } });
    const filter = { $and: conditions };
    const sOpts = this.sessionOpts();
    const docProjection = buildMongoDocProjection(options.select);
    const baseProj = docProjection ?? { value: 1 };
    let cursor = this.collection.find(
      filter,
      sOpts ? { projection: baseProj, ...sOpts } : { projection: baseProj },
    );
    if (options.sort && options.sort.length > 0) cursor = cursor.sort(compileMongoSort(options.sort));
    if (options.offset !== undefined) cursor = cursor.skip(options.offset);
    if (options.limit !== undefined) cursor = cursor.limit(options.limit);
    const docs = await cursor.toArray();
    return docs.map((doc) => ({
      key: doc._id,
      value: docProjection
        ? ((doc as any).doc !== undefined ? serializeFast((doc as any).doc) : (doc.value ?? "{}"))
        : doc.value,
    }));
  }

  async *findCursor(
    where: QueryNode,
    options: FindOptions = {},
    keyPrefix?: string,
  ): AsyncGenerator<KVEntry> {
    const conditions: Record<string, unknown>[] = [
      this.liveFilter(Date.now()),
      compileMongoFilter(where),
    ];
    if (keyPrefix) conditions.push({ _id: { $regex: `^${escapeRegex(keyPrefix)}` } });
    const filter = { $and: conditions };
    const sOpts = this.sessionOpts();
    const docProjection = buildMongoDocProjection(options.select);
    const baseProj = docProjection ?? { value: 1 };
    let cursor = this.collection.find(
      filter,
      sOpts ? { projection: baseProj, ...sOpts } : { projection: baseProj },
    );
    if (options.sort && options.sort.length > 0) cursor = cursor.sort(compileMongoSort(options.sort));
    if (options.offset !== undefined) cursor = cursor.skip(options.offset);
    if (options.limit !== undefined) cursor = cursor.limit(options.limit);
    try {
      for await (const doc of cursor) {
        yield {
          key: doc._id,
          value: docProjection
            ? ((doc as any).doc !== undefined ? serializeFast((doc as any).doc) : (doc.value ?? "{}"))
            : doc.value,
        };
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
    if (keyPrefix) conditions.push({ _id: { $regex: `^${escapeRegex(keyPrefix)}` } });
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
        } catch {
          // Ignore if collection dropped or missing
        }
      }
    } catch {
      // Ignore registry error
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

    if (!existing) {
      await registry.updateOne(
        { _id: name },
        { $setOnInsert: { schema_json: JSON.stringify(resolved) } },
        { upsert: true },
      );

      for (const [column, definition] of Object.entries(norm.keys)) {
        if (definition.index) {
          const idxOpts = typeof definition.index === "object" ? definition.index : {};
          const idxName = idxOpts.name ?? `${collName}_${column}_idx`;
          await collection.createIndex(
            { [column]: 1 },
            {
              unique: Boolean(idxOpts.unique),
              name: idxName,
            },
          );
        }
      }

      for (const index of norm.indexes) {
        const idxName = index.name ?? `${collName}_${index.keys.join("_")}_idx`;
        const indexSpec = Object.fromEntries(index.keys.map((k) => [k, 1]));
        await collection.createIndex(
          indexSpec,
          {
            unique: Boolean(index.unique),
            name: idxName,
          },
        );
      }

      await collection.createIndex({ expiresAt: 1 }, { name: `${collName}_expiresAt_idx` });
    }

    return new MongoSchemaTable(collection, registry, collName, name, resolved, this.txContext);
  }

  async dropSchemaTable(name: string): Promise<void> {
    const collName = schemaTableName(name);
    await this.db.collection(collName).drop().catch(() => {});
    try {
      const registry = this.db.collection<{ _id: string; schema_json: string }>("kvdb_schema_registry");
      await registry.deleteOne({ _id: name });
    } catch {
      // Ignore if registry does not exist
    }
  }

  async close(): Promise<void> {
    await this.client.close();
  }
}

class MongoSchemaTable<Columns extends Record<string, unknown>> implements SchemaTableDriver<unknown, Columns> {
  schema: TableSchema<Columns>;

  constructor(
    private readonly collection: Collection<SchemaDocument>,
    private readonly registry: Collection<{ _id: string; schema_json: string }>,
    private readonly physicalName: string,
    private readonly logicalName: string,
    schema: TableSchema<Columns>,
    private readonly txContext?: AsyncLocalStorage<ClientSession>,
  ) {
    this.schema = schema;
  }

  private sessionOpts(): { session: ClientSession } | undefined {
    const session = this.txContext?.getStore();
    return session ? { session } : undefined;
  }

  private get pkName(): string {
    return this.schema.primaryKey?.name ?? "key";
  }

  private get secondaryKeys(): Record<string, KeyDefinition> {
    return (this.schema.keys ?? this.schema.columns ?? {}) as Record<string, KeyDefinition>;
  }

  async setRecord(key: string | number, value: string, columns: Record<string, unknown>, ttlMs?: number): Promise<void> {
    const pk = this.pkName;
    const now = Date.now();
    const docToSet: Record<string, unknown> = {
      _id: key,
      value,
      doc: deserialize(value),
      expiresAt: expiresAtFromTtl(ttlMs, now) ?? null,
      updatedAt: now,
    };
    if (pk !== "_id") {
      docToSet[pk] = key;
    }

    for (const [name, def] of Object.entries(this.secondaryKeys)) {
      const val = columns[name];
      if (val === undefined) {
        docToSet[name] = def.default !== undefined ? def.default : null;
      } else {
        docToSet[name] = val;
      }
    }

    const sOpts = this.sessionOpts();
    await this.collection.updateOne(
      { _id: key as any },
      {
        $set: docToSet,
        $setOnInsert: { createdAt: now },
        $inc: { _v: 1 },
      } as any,
      sOpts ? { upsert: true, ...sOpts } : { upsert: true },
    );
  }

  async setRecords(
    items: Array<{
      key: string | number;
      value: string;
      columns: Record<string, unknown>;
      ttlMs?: number;
    }>,
  ): Promise<void> {
    if (items.length === 0) return;
    const pk = this.pkName;
    const now = Date.now();
    const operations = items.map((item) => {
      const docToSet: Record<string, unknown> = {
        _id: item.key,
        value: item.value,
        doc: deserialize(item.value),
        expiresAt: expiresAtFromTtl(item.ttlMs, now) ?? null,
        updatedAt: now,
      };
      if (pk !== "_id") {
        docToSet[pk] = item.key;
      }
      for (const [name, def] of Object.entries(this.secondaryKeys)) {
        const val = item.columns[name];
        docToSet[name] = val === undefined ? (def.default !== undefined ? def.default : null) : val;
      }
      return {
        updateOne: {
          filter: { _id: item.key as any },
          update: {
            $set: docToSet,
            $setOnInsert: { createdAt: now },
            $inc: { _v: 1 },
          },
          upsert: true,
        },
      };
    });
    const sOpts = this.sessionOpts();
    if (sOpts) await this.collection.bulkWrite(operations as any, sOpts);
    else await this.collection.bulkWrite(operations as any);
  }


  async getRecord(key: string | number): Promise<{ key: string | number; value: string; columns: Record<string, unknown>; expiresAt?: number } | undefined> {
    assertPrimitiveKey(key);
    const sOpts = this.sessionOpts();
    const doc = sOpts
      ? await this.collection.findOne({ _id: key as any }, sOpts)
      : await this.collection.findOne({ _id: key as any });
    if (!doc) return undefined;
    const expiresAt = (doc.expiresAt as number | null) ?? undefined;
    if (expiresAt !== undefined && expiresAt <= Date.now()) {
      await this.delete(key);
      return undefined;
    }
    return {
      key: this.parsePk(doc._id),
      value: doc.value as string,
      columns: this.extractColumns(doc),
      expiresAt,
    };
  }

  async getRecordByKey(
    keyName: string,
    keyValue: unknown,
  ): Promise<
    | {
        key: string | number;
        value: string;
        columns: Record<string, unknown>;
        expiresAt?: number;
      }
    | undefined
  > {
    const pk = this.pkName;
    if (keyName === pk || keyName === "_id") {
      return this.getRecord(keyValue as string | number);
    }
    if (!Object.hasOwn(this.secondaryKeys, keyName)) {
      throw new KvdbConfigError(`Unknown key: ${keyName}`);
    }

    // Defend against NoSQL operator injection: wrap in $eq if keyValue is an object with operator keys
    const isOperator =
      keyValue !== null &&
      typeof keyValue === "object" &&
      Object.keys(keyValue as object).some((k) => k.startsWith("$"));
    const queryVal = isOperator ? { $eq: keyValue } : keyValue;

    const sOpts = this.sessionOpts();
    let doc = sOpts
      ? await this.collection.findOne({ [keyName]: queryVal } as any, sOpts)
      : await this.collection.findOne({ [keyName]: queryVal } as any);
    if (!doc) return undefined;
    const expiresAt = (doc.expiresAt as number | null) ?? undefined;
    if (expiresAt !== undefined && expiresAt <= Date.now()) {
      await this.delete(doc._id as unknown as string | number);
      // Retry excluding expired docs in case the secondary key is non-unique
      const retryFilter = {
        [keyName]: queryVal,
        $or: [{ expiresAt: null }, { expiresAt: { $gt: Date.now() } }],
      } as any;
      doc = sOpts
        ? await this.collection.findOne(retryFilter, sOpts)
        : await this.collection.findOne(retryFilter);
      if (!doc) return undefined;
    }
    return {
      key: this.parsePk(doc._id),
      value: doc.value as string,
      columns: this.extractColumns(doc),
      expiresAt: (doc.expiresAt as number | null) ?? undefined,
    };
  }

  async updateRecord(
    key: string | number,
    mutate: (
      current:
        | {
            key: string | number;
            value: string;
            columns: Record<string, unknown>;
            expiresAt?: number;
          }
        | undefined,
    ) => UpdateResult,
  ): Promise<void> {
    assertPrimitiveKey(key);
    const pk = this.pkName;
    const sOpts = this.sessionOpts();
    for (let attempt = 0; attempt < MAX_UPDATE_ATTEMPTS; attempt++) {
      const now = Date.now();
      const doc = sOpts
        ? await this.collection.findOne({ _id: key as any }, sOpts)
        : await this.collection.findOne({ _id: key as any });
      let current:
        | {
            key: string | number;
            value: string;
            columns: Record<string, unknown>;
            expiresAt?: number;
          }
        | undefined;
      if (doc !== null) {
        const expiresAt = (doc.expiresAt as number | null) ?? undefined;
        if (expiresAt === undefined || expiresAt > now) {
          current = {
            key: this.parsePk(doc._id),
            value: doc.value as string,
            columns: this.extractColumns(doc),
            expiresAt,
          };
        }
      }
      const next = mutate(current);
      const docToSet: Record<string, unknown> = {
        _id: key,
        value: next.value,
        doc: deserialize(next.value),
        expiresAt: expiresAtFromTtl(next.ttlMs, now) ?? null,
        updatedAt: now,
      };
      if (pk !== "_id") {
        docToSet[pk] = key;
      }
      const cols = next.columns !== undefined
        ? { ...(current ? current.columns : {}), ...next.columns }
        : (current ? current.columns : {});
      for (const [name, def] of Object.entries(this.secondaryKeys)) {
        const val = cols[name];
        if (val === undefined) {
          docToSet[name] = def.default !== undefined ? def.default : null;
        } else {
          docToSet[name] = val;
        }
      }
      if (doc === null) {
        if (typeof (this.collection as any).insertOne === "function") {
          try {
            const payload = { ...docToSet, createdAt: now, _v: 1 } as any;
            if (sOpts) {
              await this.collection.insertOne(payload, sOpts);
            } else {
              await this.collection.insertOne(payload);
            }
            return;
          } catch (err: any) {
            if (err?.code === 11000) {
              continue; // Lost insert race; retry CAS loop
            }
            throw err;
          }
        }
        await this.collection.updateOne(
          { _id: key as any },
          {
            $set: docToSet,
            $setOnInsert: { createdAt: now },
            $inc: { _v: 1 },
          } as any,
          sOpts ? { upsert: true, ...sOpts } : { upsert: true },
        );
        return;
      }
      const filter: Record<string, unknown> = {
        _id: key as any,
        value: doc.value,
        expiresAt: doc.expiresAt ?? null,
      };
      if ((doc as any)._v !== undefined) {
        filter._v = (doc as any)._v;
      }
      if (current === undefined) {
        docToSet.createdAt = now;
      }
      const updateDoc = {
        $set: docToSet,
        $inc: { _v: 1 },
      } as any;
      const result = sOpts
        ? await this.collection.updateOne(filter as any, updateDoc, sOpts)
        : await this.collection.updateOne(filter as any, updateDoc);
      if (result.matchedCount === 1) return;
    }
    throw new KvdbConnectionError(
      `updateRecord("${key}") exceeded ${MAX_UPDATE_ATTEMPTS} attempts under write contention`,
    );
  }

  async delete(key: string | number): Promise<boolean> {
    assertPrimitiveKey(key);
    const sOpts = this.sessionOpts();
    return (
      sOpts
        ? await this.collection.deleteOne({ _id: key }, sOpts)
        : await this.collection.deleteOne({ _id: key })
    ).deletedCount > 0;
  }

  async deleteRecords(keys: (string | number)[]): Promise<number> {
    if (keys.length === 0) return 0;
    for (const k of keys) assertPrimitiveKey(k);
    const sOpts = this.sessionOpts();
    const result = sOpts
      ? await this.collection.deleteMany({ _id: { $in: keys } }, sOpts)
      : await this.collection.deleteMany({ _id: { $in: keys } });
    return result.deletedCount;
  }


  async clear(): Promise<void> {
    const sOpts = this.sessionOpts();
    if (sOpts) await this.collection.deleteMany({}, sOpts);
    else await this.collection.deleteMany({});
  }

  async find(where: QueryNode, options: FindOptions = {}): Promise<Array<{ key: string | number; value: string; columns: Record<string, unknown> }>> {
    const now = Date.now();
    const conditions: Record<string, unknown>[] = [
      { $or: [{ expiresAt: null }, { expiresAt: { $gt: now } }] },
      compileMongoFilter(where),
    ];
    const filter = { $and: conditions };
    const sOpts = this.sessionOpts();
    const docProjection = buildMongoDocProjection(options.select, Object.keys(this.secondaryKeys));
    const findOpts = docProjection
      ? (sOpts ? { projection: docProjection, ...sOpts } : { projection: docProjection })
      : sOpts;
    let cursor = findOpts ? this.collection.find(filter, findOpts) : this.collection.find(filter);
    if (options.sort && options.sort.length > 0) cursor = cursor.sort(compileMongoSort(options.sort));
    if (options.offset !== undefined) cursor = cursor.skip(options.offset);
    if (options.limit !== undefined) cursor = cursor.limit(options.limit);
    const docs = await cursor.toArray();
    return docs.map((doc) => ({
      key: this.parsePk(doc._id),
      value: docProjection
        ? ((doc as any).doc !== undefined ? serializeFast((doc as any).doc) : ((doc.value as string) ?? "{}"))
        : (doc.value as string),
      columns: this.extractColumns(doc),
    }));
  }

  async *findCursor(
    where: QueryNode,
    options: FindOptions = {},
  ): AsyncGenerator<{ key: string | number; value: string; columns: Record<string, unknown> }> {
    const now = Date.now();
    const conditions: Record<string, unknown>[] = [
      { $or: [{ expiresAt: null }, { expiresAt: { $gt: now } }] },
      compileMongoFilter(where),
    ];
    const filter = { $and: conditions };
    const sOpts = this.sessionOpts();
    const docProjection = buildMongoDocProjection(options.select, Object.keys(this.secondaryKeys));
    const findOpts = docProjection
      ? (sOpts ? { projection: docProjection, ...sOpts } : { projection: docProjection })
      : sOpts;
    let cursor = findOpts ? this.collection.find(filter, findOpts) : this.collection.find(filter);
    if (options.sort && options.sort.length > 0) cursor = cursor.sort(compileMongoSort(options.sort));
    if (options.offset !== undefined) cursor = cursor.skip(options.offset);
    if (options.limit !== undefined) cursor = cursor.limit(options.limit);
    try {
      for await (const doc of cursor) {
        yield {
          key: this.parsePk(doc._id),
          value: docProjection
            ? ((doc as any).doc !== undefined ? serializeFast((doc as any).doc) : ((doc.value as string) ?? "{}"))
            : (doc.value as string),
          columns: this.extractColumns(doc),
        };
      }
    } finally {
      await cursor.close().catch(() => {});
    }
  }

  async count(where: QueryNode): Promise<number> {
    const now = Date.now();
    const conditions: Record<string, unknown>[] = [
      { $or: [{ expiresAt: null }, { expiresAt: { $gt: now } }] },
      compileMongoFilter(where),
    ];
    const sOpts = this.sessionOpts();
    return sOpts
      ? this.collection.countDocuments({ $and: conditions }, sOpts)
      : this.collection.countDocuments({ $and: conditions });
  }

  async addKey(name: string, definition: KeyDefinition): Promise<void> {
    const evolved = evolveSchemaAddKey(this.schema, name, definition);
    if (schemasEqual(this.schema, evolved)) return;

    if (definition.default !== undefined) {
      await this.collection.updateMany(
        { [name]: { $exists: false } },
        { $set: { [name]: definition.default } },
      );
    }

    if (definition.index) {
      const idxOpts = typeof definition.index === "object" ? definition.index : {};
      const idxName = idxOpts.name ?? `${this.physicalName}_${name}_idx`;
      await this.collection.createIndex(
        { [name]: 1 },
        { unique: Boolean(idxOpts.unique), name: idxName },
      );
    }

    this.schema = evolved as unknown as TableSchema<Columns>;
    await this.registry.updateOne(
      { _id: this.logicalName },
      { $set: { schema_json: JSON.stringify(this.schema) } },
      { upsert: true },
    );
  }

  async addIndex(definition: TableIndexDefinition | MultiKeyIndexDefinition): Promise<void> {
    const evolved = evolveSchemaAddIndex(this.schema, definition);
    if (schemasEqual(this.schema, evolved)) return;

    const cols = definition.keys ?? definition.columns ?? [];
    const idxName = definition.name ?? `${this.physicalName}_${cols.join("_")}_idx`;
    const indexSpec = Object.fromEntries(cols.map((k) => [k, 1]));
    await this.collection.createIndex(
      indexSpec,
      { unique: Boolean(definition.unique), name: idxName },
    );

    this.schema = evolved as unknown as TableSchema<Columns>;
    await this.registry.updateOne(
      { _id: this.logicalName },
      { $set: { schema_json: JSON.stringify(this.schema) } },
      { upsert: true },
    );
  }

  private parsePk(val: unknown): string | number {
    const pkType = this.schema.primaryKey?.type ?? "string";
    return pkType === "integer" ? Number(val) : String(val);
  }

  private extractColumns(doc: Record<string, unknown>): Record<string, unknown> {
    const columns: Record<string, unknown> = {};
    for (const [name, definition] of Object.entries(this.secondaryKeys)) {
      const raw = doc[name];
      if (raw === undefined || raw === null) {
        columns[name] = raw === null ? null : (definition.default !== undefined ? definition.default : null);
      } else if (definition.type === "integer" || definition.type === "number") {
        columns[name] = Number(raw);
      } else if (definition.type === "boolean") {
        columns[name] = Boolean(raw);
      } else {
        columns[name] = raw;
      }
    }
    return columns;
  }
}

/** Escape a literal prefix for use inside a Mongo $regex anchor. */
function escapeRegex(value: string): string {
  return value.replace(/[-[\]{}()*+?.,\\^$|#\s]/g, "\\$&");
}

function assertPrimitiveKey(key: unknown): void {
  if (typeof key !== "string" && (typeof key !== "number" || !Number.isFinite(key))) {
    throw new KvdbQueryError(`Invalid key type: expected string or finite number, got ${typeof key}`);
  }
}
