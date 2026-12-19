// MongoDB physical Multi-Key / SchemaTableDriver implementation.

import { AsyncLocalStorage } from "node:async_hooks";
import type { Collection, ClientSession } from "mongodb";
import type { SchemaTableDriver, UpdateResult } from "../types.js";
import type { QueryNode, FindOptions } from "../../query/ast.js";
import { compileMongoFilter, compileMongoSort } from "./compiler.js";
import { buildMongoDocProjection } from "../../query/projection.js";
import { expiresAtFromTtl } from "../../core/expiry.js";
import { deserialize, serializeFast } from "../../core/serializer.js";
import { KvdbConfigError, KvdbConnectionError } from "../../core/errors.js";
import { assertPrimitiveKey } from "../../core/table-mutations.js";
import { validateQueryColumns } from "../shared/schema-helpers.js";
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

export interface SchemaDocument {
  _id: string | number;
  value: string;
  doc: unknown;
  expiresAt: number | null;
  createdAt: number;
  updatedAt: number;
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
    return (this.schema.keys ?? this.schema.columns ?? {}) as Record<string, KeyDefinition>;
  }

  async setRecord(
    key: string | number,
    value: string,
    columns: Record<string, unknown>,
    ttlMs?: number,
  ): Promise<void> {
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
    const hasUserCreatedAt = Object.hasOwn(this.secondaryKeys, "createdAt");
    const updatePayload: Record<string, unknown> = {
      $set: docToSet,
      $inc: { _v: 1 },
    };
    if (!hasUserCreatedAt) {
      updatePayload.$setOnInsert = { createdAt: now };
    }
    await this.collection.updateOne(
      { _id: key as any },
      updatePayload as any,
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
      const update: Record<string, unknown> = {
        $set: docToSet,
        $inc: { _v: 1 },
      };
      if (!hasUserCreatedAt) {
        update.$setOnInsert = { createdAt: now };
      }
      return {
        updateOne: {
          filter: { _id: item.key as any },
          update,
          upsert: true,
        },
      };
    });
    const sOpts = this.sessionOpts();
    if (sOpts) await this.collection.bulkWrite(operations as any, sOpts);
    else await this.collection.bulkWrite(operations as any);
  }

  async getRecord(key: string | number): Promise<MongoSchemaRowRecord | undefined> {
    assertPrimitiveKey(key);
    const sOpts = this.sessionOpts();
    const doc = sOpts
      ? await this.collection.findOne({ _id: key as any }, sOpts)
      : await this.collection.findOne({ _id: key as any });
    if (!doc) return undefined;
    const expiresAt = (doc.expiresAt as number | null) ?? undefined;
    const now = Date.now();
    if (expiresAt !== undefined && expiresAt <= now) {
      const delFilter = { _id: key as any, expiresAt: { $ne: null, $lte: now } };
      if (sOpts) await this.collection.deleteOne(delFilter, sOpts);
      else await this.collection.deleteOne(delFilter);
      return undefined;
    }
    return {
      key: this.parsePk(doc._id),
      value: doc.value as string,
      columns: this.extractColumns(doc),
      expiresAt,
    };
  }

  async getRecords(keys: (string | number)[]): Promise<(MongoSchemaRowRecord | undefined)[]> {
    if (keys.length === 0) return [];
    for (const k of keys) assertPrimitiveKey(k);
    const sOpts = this.sessionOpts();
    const cursor = sOpts
      ? this.collection.find({ _id: { $in: keys as any } }, sOpts)
      : this.collection.find({ _id: { $in: keys as any } });
    const docs = await cursor.toArray();
    const now = Date.now();
    const byKey = new Map<string | number, MongoSchemaRowRecord>();
    const expiredKeys: (string | number)[] = [];
    for (const doc of docs) {
      const parsedKey = this.parsePk(doc._id);
      const expiresAt = (doc.expiresAt as number | null) ?? undefined;
      if (expiresAt !== undefined && expiresAt <= now) {
        expiredKeys.push(parsedKey);
        continue;
      }
      byKey.set(parsedKey, {
        key: parsedKey,
        value: doc.value as string,
        columns: this.extractColumns(doc),
        expiresAt,
      });
    }
    if (expiredKeys.length > 0) {
      const delFilter = { _id: { $in: expiredKeys }, expiresAt: { $ne: null, $lte: now } };
      if (sOpts) await this.collection.deleteMany(delFilter as any, sOpts);
      else await this.collection.deleteMany(delFilter as any);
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
    const now = Date.now();
    if (expiresAt !== undefined && expiresAt <= now) {
      const delFilter = { _id: doc._id as any, expiresAt: { $ne: null, $lte: now } };
      if (sOpts) await this.collection.deleteOne(delFilter, sOpts);
      else await this.collection.deleteOne(delFilter);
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
    mutate: (current: MongoSchemaRowRecord | undefined) => UpdateResult,
  ): Promise<void> {
    assertPrimitiveKey(key);
    const pk = this.pkName;
    const sOpts = this.sessionOpts();
    for (let attempt = 0; attempt < MAX_UPDATE_ATTEMPTS; attempt++) {
      const now = Date.now();
      const doc = sOpts
        ? await this.collection.findOne({ _id: key as any }, sOpts)
        : await this.collection.findOne({ _id: key as any });
      let current: MongoSchemaRowRecord | undefined;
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
      const cols =
        next.columns !== undefined
          ? { ...(current ? current.columns : {}), ...next.columns }
          : current
            ? current.columns
            : {};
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
            if (err?.code === 11000 && !sOpts) {
              continue;
            }
            throw err;
          }
        }
        const upsertUpdate: Record<string, unknown> = {
          $set: docToSet,
          $inc: { _v: 1 },
        };
        if (!Object.hasOwn(this.secondaryKeys, "createdAt")) {
          upsertUpdate.$setOnInsert = { createdAt: now };
        }
        await this.collection.updateOne(
          { _id: key as any },
          upsertUpdate as any,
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
      if (current === undefined && !Object.hasOwn(this.secondaryKeys, "createdAt")) {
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
      if (sOpts) {
        throw new KvdbConnectionError(`updateRecord("${key}") encountered write conflict inside transaction`);
      }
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

  async find(
    where: QueryNode,
    options: FindOptions = {},
  ): Promise<Array<{ key: string | number; value: string; columns: Record<string, unknown> }>> {
    validateQueryColumns(where, this.schema);
    if (options.limit === 0) return [];
    const now = Date.now();
    const conditions: Record<string, unknown>[] = [
      { $or: [{ expiresAt: null }, { expiresAt: { $gt: now } }] },
      compileMongoFilter(where),
    ];
    const filter = { $and: conditions };
    const sOpts = this.sessionOpts();
    const docProjection = buildMongoDocProjection(options.select, Object.keys(this.secondaryKeys));
    const findOpts = docProjection
      ? sOpts
        ? { projection: docProjection, ...sOpts }
        : { projection: docProjection }
      : sOpts;
    let cursor = findOpts ? this.collection.find(filter, findOpts) : this.collection.find(filter);
    if (options.sort && options.sort.length > 0) cursor = cursor.sort(compileMongoSort(options.sort));
    if (options.offset !== undefined) cursor = cursor.skip(options.offset);
    if (options.limit !== undefined) cursor = cursor.limit(options.limit);
    const docs = await cursor.toArray();
    return docs.map((doc) => ({
      key: this.parsePk(doc._id),
      value: docProjection
        ? (doc as any).doc !== undefined
          ? serializeFast((doc as any).doc)
          : ((doc.value as string) ?? "{}")
        : (doc.value as string),
      columns: this.extractColumns(doc),
    }));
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
    const findOpts = docProjection
      ? sOpts
        ? { projection: docProjection, ...sOpts }
        : { projection: docProjection }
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
            ? (doc as any).doc !== undefined
              ? serializeFast((doc as any).doc)
              : ((doc.value as string) ?? "{}")
            : (doc.value as string),
          columns: this.extractColumns(doc),
        };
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
    const counts: Record<string, number> = {};
    for (const row of rows) {
      if (row._id !== null && row._id !== undefined) {
        counts[String(row._id)] = Number(row.count);
      }
    }
    return counts;
  }

  async getExistingKeys(keys: (string | number)[]): Promise<Set<string | number>> {
    const existing = new Set<string | number>();
    if (keys.length === 0) return existing;
    for (const k of keys) assertPrimitiveKey(k);
    const filter = {
      _id: { $in: keys as any },
      $or: [{ expiresAt: null }, { expiresAt: { $gt: Date.now() } }],
    } as any;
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
    await this.collection.createIndex(indexSpec, {
      unique: Boolean(definition.unique),
      name: idxName,
    });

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
        columns[name] =
          raw === null ? null : definition.default !== undefined ? definition.default : null;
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
