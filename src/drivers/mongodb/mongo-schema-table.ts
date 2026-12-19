// MongoDB physical Multi-Key / SchemaTableDriver implementation.

import { AsyncLocalStorage } from "node:async_hooks";
import type { Collection, ClientSession, AnyBulkWriteOperation, Filter, UpdateFilter } from "mongodb";
import type { SchemaTableDriver, UpdateResult } from "../types.js";
import type { QueryNode, FindOptions } from "../../query/ast.js";
import { compileMongoFilter, compileMongoSort } from "./compiler.js";
import { buildMongoDocProjection } from "../../query/projection.js";
import { expiresAtFromTtl, isImmediateExpiryTtl } from "../../core/expiry.js";
import { deserialize, serialize, serializeFast, stableStringify } from "../../core/serializer.js";
import { KvdbConfigError, KvdbConnectionError } from "../../core/errors.js";
import { assertPrimitiveKey } from "../../core/table-mutations.js";
import {
  applyMissingColumnDefault,
  normalizeGroupCountKey,
  safeIndexName,
  validateQueryColumns,
} from "../shared/schema-helpers.js";
import type {
  TableSchema,
  KeyDefinition,
  TableIndexDefinition,
  MultiKeyIndexDefinition,
} from "../../core/table-schema.js";
import {
  evolveSchemaAddKey,
  evolveSchemaAddIndex,
  schemasEqual,
} from "../../core/table-schema.js";

const MAX_UPDATE_ATTEMPTS = 256;
const MAX_SCHEMA_UPDATE_ATTEMPTS = 8;

export function mongoErrorCode(err: unknown): number | undefined {
  if (!err || typeof err !== "object") return undefined;
  const code = (err as { code?: unknown }).code;
  return typeof code === "number" ? code : undefined;
}

function canonicalizeJsonColumn(value: unknown): unknown {
  if (value === null || typeof value !== "object") return value;
  return deserialize(serialize(value));
}

function mongoScalarType(def: KeyDefinition | undefined): string | undefined {
  switch (def?.type) {
    case "string":
      return "string";
    case "integer":
    case "number":
      return "number";
    case "boolean":
      return "bool";
    default:
      return undefined;
  }
}

export function buildMongoUniquePartialFilter(
  keys: string[],
  schemaKeys: Record<string, KeyDefinition>,
  pkName?: string,
): Record<string, unknown> | undefined {
  const clauses: Record<string, unknown>[] = [];
  for (const k of keys) {
    if (pkName && k === pkName) continue;
    const def = Object.hasOwn(schemaKeys, k) ? schemaKeys[k] : undefined;
    if (!def || def.nullable === false) continue;
    const scalarType = mongoScalarType(def);
    if (scalarType) {
      clauses.push({ [k]: { $type: scalarType } });
    } else if (def.type === "json") {
      // MongoDB `partialFilterExpression` forbids `$or` and `$type: [...]`, so arbitrary
      // nullable multi-type `json` columns cannot enforce SQL-compatible unique-null semantics.
      throw new KvdbConfigError(
        `MongoDB does not support unique indexes on nullable "json" key "${k}". ` +
          `Set nullable: false or use a scalar key type (string/integer/number/boolean).`,
      );
    }
  }
  if (clauses.length === 0) return undefined;
  if (clauses.length === 1) return clauses[0];
  return { $and: clauses };
}

export async function createMongoIndexSafe(
  collection: Collection<SchemaDocument>,
  indexSpec: Record<string, 1 | -1>,
  options: { name: string; unique?: boolean; partialFilterExpression?: Record<string, unknown> },
): Promise<void> {
  const createOpts: {
    name: string;
    unique: boolean;
    partialFilterExpression?: Record<string, unknown>;
  } = {
    unique: Boolean(options.unique),
    name: options.name,
  };
  if (options.partialFilterExpression) {
    createOpts.partialFilterExpression = options.partialFilterExpression;
  }
  try {
    await collection.createIndex(indexSpec, createOpts);
  } catch (err: unknown) {
    const code = mongoErrorCode(err);
    if (code !== 85 && code !== 86) {
      throw err;
    }
    if (
      await hasMatchingMongoIndex(
        collection,
        indexSpec,
        Boolean(options.unique),
        options.partialFilterExpression,
      )
    ) {
      return;
    }
    throw err;
  }
}

async function hasMatchingMongoIndex(
  collection: Collection<SchemaDocument>,
  indexSpec: Record<string, 1 | -1>,
  unique: boolean,
  partialFilterExpression?: Record<string, unknown>,
): Promise<boolean> {
  if (typeof (collection as { indexes?: unknown }).indexes !== "function") {
    return false;
  }
  try {
    const existing = await collection.indexes();
    const targetEntries = Object.entries(indexSpec);
    const targetPartial = partialFilterExpression
      ? stableStringify(partialFilterExpression)
      : undefined;
    return existing.some((idx) => {
      const idxKey = idx.key as Record<string, unknown> | undefined;
      if (!idxKey) return false;
      const idxEntries = Object.entries(idxKey);
      const sameKey =
        idxEntries.length === targetEntries.length &&
        idxEntries.every(
          ([k, v], i) => k === targetEntries[i]![0] && v === targetEntries[i]![1],
        );
      if (!sameKey || Boolean(idx.unique) !== unique) return false;
      const existingPartial = idx.partialFilterExpression
        ? stableStringify(idx.partialFilterExpression)
        : undefined;
      return existingPartial === targetPartial;
    });
  } catch {
    return false;
  }
}

export interface SchemaDocument {
  _id: string | number;
  value: string;
  doc: unknown;
  expiresAt: number | null;
  createdAt?: number;
  updatedAt?: number;
  _v?: number;
  [key: string]: unknown;
}

export type MongoSchemaRowRecord = {
  key: string | number;
  value: string;
  columns: Record<string, unknown>;
  expiresAt?: number;
};

export class MongoSchemaTable<Columns extends Record<string, unknown>>
  implements SchemaTableDriver<unknown, Columns>
{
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
    return this.schema.keys;
  }

  private get hasTimestamps(): boolean {
    return this.schema.timestamps !== false;
  }

  async setRecord(
    key: string | number,
    value: string,
    columns: Record<string, unknown>,
    ttlMs?: number,
  ): Promise<void> {
    assertPrimitiveKey(key);
    if (ttlMs !== undefined && (Number.isNaN(ttlMs) || ttlMs <= 0)) {
      await this.delete(key);
      return;
    }
    const pk = this.pkName;
    const now = Date.now();
    const hasUserCreatedAt = Object.hasOwn(this.secondaryKeys, "createdAt");
    const hasUserUpdatedAt = Object.hasOwn(this.secondaryKeys, "updatedAt");
    const docToSet: Record<string, unknown> = {
      _id: key,
      value,
      doc: deserialize(value),
      expiresAt: expiresAtFromTtl(ttlMs, now) ?? null,
    };
    if (this.hasTimestamps && !hasUserUpdatedAt) {
      docToSet.updatedAt = now;
    }
    if (pk !== "_id") {
      docToSet[pk] = key;
    }

    for (const [name, def] of Object.entries(this.secondaryKeys)) {
      const val = columns[name];
      const resolvedVal = val === undefined ? applyMissingColumnDefault(def) : val;
      docToSet[name] = def.type === "json" ? canonicalizeJsonColumn(resolvedVal) : resolvedVal;
    }

    const sOpts = this.sessionOpts();
    const updatePayload = {
      $set: docToSet,
      $inc: { _v: 1 },
      ...(this.hasTimestamps && !hasUserCreatedAt ? { $setOnInsert: { createdAt: now } } : {}),
    } as unknown as UpdateFilter<SchemaDocument>;
    await this.collection.updateOne(
      { _id: key },
      updatePayload,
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
    const hasUserCreatedAt = Object.hasOwn(this.secondaryKeys, "createdAt");
    const hasUserUpdatedAt = Object.hasOwn(this.secondaryKeys, "updatedAt");
    const operations: AnyBulkWriteOperation<SchemaDocument>[] = items.map((item) => {
      assertPrimitiveKey(item.key);
      if (item.ttlMs !== undefined && (Number.isNaN(item.ttlMs) || item.ttlMs <= 0)) {
        return {
          deleteOne: {
            filter: { _id: item.key },
          },
        };
      }
      const docToSet: Record<string, unknown> = {
        _id: item.key,
        value: item.value,
        doc: deserialize(item.value),
        expiresAt: expiresAtFromTtl(item.ttlMs, now) ?? null,
      };
      if (this.hasTimestamps && !hasUserUpdatedAt) {
        docToSet.updatedAt = now;
      }
      if (pk !== "_id") {
        docToSet[pk] = item.key;
      }
      for (const [name, def] of Object.entries(this.secondaryKeys)) {
        const val = item.columns[name];
        const resolvedVal = val === undefined ? applyMissingColumnDefault(def) : val;
        docToSet[name] = def.type === "json" ? canonicalizeJsonColumn(resolvedVal) : resolvedVal;
      }
      const update = {
        $set: docToSet,
        $inc: { _v: 1 },
        ...(this.hasTimestamps && !hasUserCreatedAt ? { $setOnInsert: { createdAt: now } } : {}),
      } as unknown as UpdateFilter<SchemaDocument>;
      return {
        updateOne: {
          filter: { _id: item.key },
          update,
          upsert: true,
        },
      };
    });
    const sOpts = this.sessionOpts();
    if (sOpts) await this.collection.bulkWrite(operations, sOpts);
    else await this.collection.bulkWrite(operations);
  }

  async getRecord(key: string | number): Promise<MongoSchemaRowRecord | undefined> {
    assertPrimitiveKey(key);
    const sOpts = this.sessionOpts();
    const doc = sOpts
      ? await this.collection.findOne({ _id: key }, sOpts)
      : await this.collection.findOne({ _id: key });
    if (!doc) return undefined;
    const expiresAt = doc.expiresAt ?? undefined;
    const now = Date.now();
    if (expiresAt !== undefined && expiresAt <= now) {
      const delFilter: Filter<SchemaDocument> = { _id: key, expiresAt: { $ne: null, $lte: now } };
      if (sOpts) await this.collection.deleteOne(delFilter, sOpts);
      else await this.collection.deleteOne(delFilter);
      return undefined;
    }
    return {
      key: this.parsePk(doc._id),
      value: doc.value,
      columns: this.extractColumns(doc),
      expiresAt,
    };
  }

  async getRecords(keys: (string | number)[]): Promise<(MongoSchemaRowRecord | undefined)[]> {
    if (keys.length === 0) return [];
    for (const k of keys) assertPrimitiveKey(k);
    const sOpts = this.sessionOpts();
    const filter: Filter<SchemaDocument> = { _id: { $in: keys } };
    const cursor = sOpts
      ? this.collection.find(filter, sOpts)
      : this.collection.find(filter);
    const docs = await cursor.toArray();
    const now = Date.now();
    const byKey = new Map<string | number, MongoSchemaRowRecord>();
    const expiredKeys: (string | number)[] = [];
    for (const doc of docs) {
      const parsedKey = this.parsePk(doc._id);
      const expiresAt = doc.expiresAt ?? undefined;
      if (expiresAt !== undefined && expiresAt <= now) {
        expiredKeys.push(parsedKey);
        continue;
      }
      byKey.set(parsedKey, {
        key: parsedKey,
        value: doc.value,
        columns: this.extractColumns(doc),
        expiresAt,
      });
    }
    if (expiredKeys.length > 0) {
      const delFilter: Filter<SchemaDocument> = {
        _id: { $in: expiredKeys },
        expiresAt: { $ne: null, $lte: now },
      };
      if (sOpts) await this.collection.deleteMany(delFilter, sOpts);
      else await this.collection.deleteMany(delFilter);
    }
    return keys.map((k) => byKey.get(k));
  }

  async getRecordByKey(keyName: string, keyValue: unknown): Promise<MongoSchemaRowRecord | undefined> {
    const pk = this.pkName;
    if (keyName === pk || keyName === "_id") {
      return this.getRecord(keyValue as string | number);
    }
    if (!Object.hasOwn(this.secondaryKeys, keyName)) {
      throw new KvdbConfigError(`Unknown key: ${keyName}`);
    }

    const def = this.secondaryKeys[keyName]!;
    const rawQueryVal = def.type === "json" ? canonicalizeJsonColumn(keyValue) : keyValue;
    const isOperator =
      rawQueryVal !== null &&
      typeof rawQueryVal === "object" &&
      Object.keys(rawQueryVal as object).some((k) => k.startsWith("$"));
    const queryVal = isOperator ? { $eq: rawQueryVal } : rawQueryVal;

    const sOpts = this.sessionOpts();
    const keyFilter: Filter<SchemaDocument> = { [keyName]: queryVal };
    let doc = sOpts
      ? await this.collection.findOne(keyFilter, sOpts)
      : await this.collection.findOne(keyFilter);
    if (!doc) return undefined;
    const expiresAt = doc.expiresAt ?? undefined;
    const now = Date.now();
    if (expiresAt !== undefined && expiresAt <= now) {
      const delFilter: Filter<SchemaDocument> = { _id: doc._id, expiresAt: { $ne: null, $lte: now } };
      if (sOpts) await this.collection.deleteOne(delFilter, sOpts);
      else await this.collection.deleteOne(delFilter);
      const retryFilter: Filter<SchemaDocument> = {
        [keyName]: queryVal,
        $or: [{ expiresAt: null }, { expiresAt: { $gt: Date.now() } }],
      };
      doc = sOpts
        ? await this.collection.findOne(retryFilter, sOpts)
        : await this.collection.findOne(retryFilter);
      if (!doc) return undefined;
    }
    return {
      key: this.parsePk(doc._id),
      value: doc.value,
      columns: this.extractColumns(doc),
      expiresAt: doc.expiresAt ?? undefined,
    };
  }

  async updateRecord(
    key: string | number,
    mutate: (current: MongoSchemaRowRecord | undefined) => UpdateResult,
  ): Promise<void> {
    assertPrimitiveKey(key);
    const pk = this.pkName;
    const hasUserCreatedAt = Object.hasOwn(this.secondaryKeys, "createdAt");
    const hasUserUpdatedAt = Object.hasOwn(this.secondaryKeys, "updatedAt");
    const sOpts = this.sessionOpts();
    for (let attempt = 0; attempt < MAX_UPDATE_ATTEMPTS; attempt++) {
      const now = Date.now();
      const doc = sOpts
        ? await this.collection.findOne({ _id: key }, sOpts)
        : await this.collection.findOne({ _id: key });
      let current: MongoSchemaRowRecord | undefined;
      if (doc !== null) {
        const expiresAt = doc.expiresAt ?? undefined;
        if (expiresAt === undefined || expiresAt > now) {
          current = {
            key: this.parsePk(doc._id),
            value: doc.value,
            columns: this.extractColumns(doc),
            expiresAt,
          };
        }
      }
      const next = mutate(current);
      if (isImmediateExpiryTtl(next.ttlMs)) {
        if (doc === null) return;
        const delFilter: Filter<SchemaDocument> = {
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
            `updateRecord("${key}") encountered write conflict inside transaction`,
            { detailCode: "WRITE_CONTENTION" },
          );
        }
        continue;
      }
      const docToSet: Record<string, unknown> = {
        _id: key,
        value: next.value,
        doc: deserialize(next.value),
        expiresAt: expiresAtFromTtl(next.ttlMs, now) ?? null,
      };
      if (this.hasTimestamps && !hasUserUpdatedAt) {
        docToSet.updatedAt = now;
      }
      if (pk !== "_id") {
        docToSet[pk] = key;
      }
      const cols =
        next.columns !== undefined
          ? { ...(current ? current.columns : {}), ...next.columns }
          : current
            ? current.columns
            : {};
      for (const [name, def] of Object.entries(this.secondaryKeys)) {
        const val = cols[name];
        const resolvedVal = val === undefined ? applyMissingColumnDefault(def) : val;
        docToSet[name] = def.type === "json" ? canonicalizeJsonColumn(resolvedVal) : resolvedVal;
      }
      if (doc === null) {
        if (typeof (this.collection as { insertOne?: unknown }).insertOne === "function") {
          try {
            const payload = {
              ...docToSet,
              ...(this.hasTimestamps && !hasUserCreatedAt ? { createdAt: now } : {}),
              _v: 1,
            } as SchemaDocument;
            if (sOpts) {
              await this.collection.insertOne(payload, sOpts);
            } else {
              await this.collection.insertOne(payload);
            }
            return;
          } catch (err: unknown) {
            if ((err as { code?: unknown } | null)?.code === 11000 && !sOpts) {
              continue;
            }
            throw err;
          }
        }
        const upsertUpdate = {
          $set: docToSet,
          $inc: { _v: 1 },
          ...(this.hasTimestamps && !hasUserCreatedAt ? { $setOnInsert: { createdAt: now } } : {}),
        } as unknown as UpdateFilter<SchemaDocument>;
        await this.collection.updateOne(
          { _id: key },
          upsertUpdate,
          sOpts ? { upsert: true, ...sOpts } : { upsert: true },
        );
        return;
      }
      const filter: Filter<SchemaDocument> = {
        _id: key,
        value: doc.value,
        expiresAt: doc.expiresAt ?? null,
        _v: doc._v !== undefined ? doc._v : { $exists: false },
      };
      if (current === undefined && this.hasTimestamps && !hasUserCreatedAt) {
        docToSet.createdAt = now;
      }
      const updateDoc = {
        $set: docToSet,
        $inc: { _v: 1 },
      } as unknown as UpdateFilter<SchemaDocument>;
      const result = sOpts
        ? await this.collection.updateOne(filter, updateDoc, sOpts)
        : await this.collection.updateOne(filter, updateDoc);
      if (result.matchedCount === 1) return;
      if (sOpts) {
        throw new KvdbConnectionError(
          `updateRecord("${key}") encountered write conflict inside transaction`,
          { detailCode: "WRITE_CONTENTION" },
        );
      }
    }
    throw new KvdbConnectionError(
      `updateRecord("${key}") exceeded ${MAX_UPDATE_ATTEMPTS} attempts under write contention`,
      { detailCode: "WRITE_CONTENTION" },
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

  async find(
    where: QueryNode,
    options: FindOptions = {},
  ): Promise<Array<{ key: string | number; value: string; columns: Record<string, unknown> }>> {
    const out: Array<{ key: string | number; value: string; columns: Record<string, unknown> }> = [];
    for await (const row of this.findCursor(where, options)) {
      out.push(row);
    }
    return out;
  }

  async *findCursor(
    where: QueryNode,
    options: FindOptions = {},
  ): AsyncGenerator<{ key: string | number; value: string; columns: Record<string, unknown> }> {
    validateQueryColumns(where, this.schema);
    if (options.limit === 0) return;
    const now = Date.now();
    const conditions: Record<string, unknown>[] = [
      { $or: [{ expiresAt: null }, { expiresAt: { $gt: now } }] },
      compileMongoFilter(where),
    ];
    const filter = { $and: conditions };
    const sOpts = this.sessionOpts();
    const docProjection = buildMongoDocProjection(options.select, Object.keys(this.secondaryKeys));
    const effectiveProjection = docProjection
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
      : undefined;
    const findOpts = effectiveProjection
      ? sOpts
        ? { projection: effectiveProjection, ...sOpts }
        : { projection: effectiveProjection }
      : sOpts;
    let cursor = findOpts ? this.collection.find(filter, findOpts) : this.collection.find(filter);
    if (options.sort && options.sort.length > 0) cursor = cursor.sort(compileMongoSort(options.sort));
    if (options.offset !== undefined) cursor = cursor.skip(options.offset);
    if (options.limit !== undefined) cursor = cursor.limit(options.limit);
    const mapDoc = (doc: SchemaDocument) => ({
      key: this.parsePk(doc._id),
      value: docProjection
        ? doc.value !== undefined
          ? doc.value
          : doc.doc !== undefined
            ? serializeFast(doc.doc)
            : "{}"
        : doc.value,
      columns: this.extractColumns(doc),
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

  async count(where: QueryNode): Promise<number> {
    validateQueryColumns(where, this.schema);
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

  async countByColumn(columnName: string): Promise<Record<string, number>> {
    if (columnName !== this.pkName && !Object.hasOwn(this.secondaryKeys, columnName)) {
      throw new KvdbConfigError(`Unknown key: ${columnName}`);
    }
    const pipeline = [
      { $match: { $or: [{ expiresAt: null }, { expiresAt: { $gt: Date.now() } }] } },
      { $group: { _id: `$${columnName}`, count: { $sum: 1 } } },
    ];
    const sOpts = this.sessionOpts();
    const cursor = sOpts
      ? this.collection.aggregate(pipeline, sOpts)
      : this.collection.aggregate(pipeline);
    const rows = await cursor.toArray();
    const colType =
      columnName === this.pkName
        ? (this.schema.primaryKey?.type ?? "string")
        : this.secondaryKeys[columnName]?.type;
    const counts: Record<string, number> = {};
    for (const row of rows) {
      if (row._id !== null && row._id !== undefined) {
        const bucketKey = normalizeGroupCountKey(row._id, colType);
        counts[bucketKey] = (counts[bucketKey] ?? 0) + Number(row.count);
      }
    }
    return counts;
  }

  async getExistingKeys(keys: (string | number)[]): Promise<Set<string | number>> {
    const existing = new Set<string | number>();
    if (keys.length === 0) return existing;
    for (const k of keys) assertPrimitiveKey(k);
    const filter: Filter<SchemaDocument> = {
      _id: { $in: keys },
      $or: [{ expiresAt: null }, { expiresAt: { $gt: Date.now() } }],
    };
    const sOpts = this.sessionOpts();
    const cursor = sOpts
      ? this.collection.find(filter, { ...sOpts, projection: { _id: 1 } })
      : this.collection.find(filter, { projection: { _id: 1 } });
    const docs = await cursor.toArray();
    for (const doc of docs) {
      existing.add(this.parsePk(doc._id));
    }
    return existing;
  }

  async addKey(name: string, definition: KeyDefinition): Promise<void> {
    const evolved = evolveSchemaAddKey(this.schema, name, definition);
    if (schemasEqual(this.schema, evolved)) return;

    const sOpts = this.sessionOpts();
    if (definition.default !== undefined) {
      const filter: Filter<SchemaDocument> = { [name]: { $exists: false } };
      const defaultVal =
        definition.type === "json"
          ? canonicalizeJsonColumn(definition.default)
          : definition.default;
      const update: UpdateFilter<SchemaDocument> = { $set: { [name]: defaultVal } };
      if (sOpts) await this.collection.updateMany(filter, update, sOpts);
      else await this.collection.updateMany(filter, update);
    }

    if (definition.index) {
      const idxOpts = typeof definition.index === "object" ? definition.index : {};
      const idxName = safeIndexName(idxOpts.name ?? `${this.physicalName}_${name}_idx`);
      const partialFilterExpression = idxOpts.unique
        ? buildMongoUniquePartialFilter([name], { ...this.secondaryKeys, [name]: definition }, this.pkName)
        : undefined;
      // Do not attach session to createIndex: MongoDB disallows createIndex on existing
      // collections inside multi-document transactions on many server versions/configs.
      await createMongoIndexSafe(
        this.collection,
        { [name]: 1 },
        {
          unique: Boolean(idxOpts.unique),
          name: idxName,
          ...(partialFilterExpression ? { partialFilterExpression } : {}),
        },
      );
    }

    await this.persistEvolvedSchema(
      (base) => evolveSchemaAddKey(base, name, definition) as unknown as TableSchema<Columns>,
    );
  }

  async addIndex(definition: TableIndexDefinition | MultiKeyIndexDefinition): Promise<void> {
    const evolved = evolveSchemaAddIndex(this.schema, definition);
    if (schemasEqual(this.schema, evolved)) return;

    const cols = definition.keys;
    const idxName = safeIndexName(definition.name ?? `${this.physicalName}_${cols.join("_")}_idx`);
    const indexSpec = Object.fromEntries(cols.map((k) => [k, 1 as const]));
    const partialFilterExpression = definition.unique
      ? buildMongoUniquePartialFilter(cols, this.secondaryKeys, this.pkName)
      : undefined;
    // Do not attach session to createIndex (see addKey note).
    await createMongoIndexSafe(this.collection, indexSpec, {
      unique: Boolean(definition.unique),
      name: idxName,
      ...(partialFilterExpression ? { partialFilterExpression } : {}),
    });

    await this.persistEvolvedSchema(
      (base) => evolveSchemaAddIndex(base, definition) as unknown as TableSchema<Columns>,
    );
  }

  private async persistEvolvedSchema(
    apply: (base: TableSchema<Columns>) => TableSchema<Columns>,
  ): Promise<void> {
    const sOpts = this.sessionOpts();
    for (let attempt = 0; attempt < MAX_SCHEMA_UPDATE_ATTEMPTS; attempt++) {
      const currentDoc = sOpts
        ? await this.registry.findOne({ _id: this.logicalName }, sOpts)
        : await this.registry.findOne({ _id: this.logicalName });
      const currentSchema = currentDoc
        ? (JSON.parse(currentDoc.schema_json) as TableSchema<Columns>)
        : this.schema;
      const nextSchema = apply(currentSchema);
      if (schemasEqual(currentSchema, nextSchema)) {
        this.schema = currentSchema;
        return;
      }
      const nextJson = JSON.stringify(nextSchema);
      if (!currentDoc) {
        try {
          await this.registry.updateOne(
            { _id: this.logicalName },
            { $setOnInsert: { schema_json: nextJson } },
            sOpts ? { upsert: true, ...sOpts } : { upsert: true },
          );
          const verifyDoc = sOpts
            ? await this.registry.findOne({ _id: this.logicalName }, sOpts)
            : await this.registry.findOne({ _id: this.logicalName });
          if (verifyDoc && verifyDoc.schema_json === nextJson) {
            this.schema = nextSchema;
            return;
          }
          continue;
        } catch (err: unknown) {
          if (mongoErrorCode(err) === 11000 && !sOpts) {
            continue;
          }
          throw err;
        }
      }
      const res = sOpts
        ? await this.registry.updateOne(
            { _id: this.logicalName, schema_json: currentDoc.schema_json },
            { $set: { schema_json: nextJson } },
            sOpts,
          )
        : await this.registry.updateOne(
            { _id: this.logicalName, schema_json: currentDoc.schema_json },
            { $set: { schema_json: nextJson } },
          );
      if (res.matchedCount === 1) {
        this.schema = nextSchema;
        return;
      }
      if (sOpts) {
        throw new KvdbConnectionError(
          `Concurrent schema update conflict for table "${this.logicalName}" inside transaction`,
          { detailCode: "WRITE_CONTENTION" },
        );
      }
    }
    throw new KvdbConnectionError(
      `Exceeded ${MAX_SCHEMA_UPDATE_ATTEMPTS} retries updating schema registry for table "${this.logicalName}"`,
      { detailCode: "WRITE_CONTENTION" },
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
        columns[name] = raw === null ? null : applyMissingColumnDefault(definition);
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
