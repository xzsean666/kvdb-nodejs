import type { JsonValue } from "../types/json.js";
import { KvdbSchemaError } from "./errors.js";
import { serializeFast, stableStringify } from "./serializer.js";

/** Supported data types for secondary and primary keys. */
export type KeyType = "string" | "integer" | "number" | "boolean" | "json";
export type PrimaryKeyType = "string" | "integer";

/** Backward-compatible alias for KeyType. */
export type PhysicalColumnType = KeyType;

export interface KeyIndexOptions {
  name?: string;
  unique?: boolean;
}

/** Backward-compatible alias for KeyIndexOptions. */
export type ColumnIndexOptions = KeyIndexOptions;

export interface KeyDefinition<T extends KeyType = KeyType> {
  type: T;
  nullable?: boolean;
  default?: unknown;
  index?: boolean | KeyIndexOptions;
  /**
   * Optional dotted path into `value` used for automatic key extraction on write/update
   * (e.g. "address.city"). Defaults to the key's own property name on `value`.
   */
  path?: string;
}

/** Backward-compatible alias for KeyDefinition. */
export type ColumnDefinition = KeyDefinition;

export interface PrimaryKeyDefinition<T extends PrimaryKeyType = PrimaryKeyType> {
  name: string;
  type?: T;
}

export interface TableIndexDefinition {
  name?: string;
  columns: string[];
  keys?: string[];
  unique?: boolean;
}

export interface MultiKeyIndexDefinition {
  name?: string;
  keys?: string[];
  columns?: string[];
  unique?: boolean;
}

export interface MultiKeySchema<
  Keys extends Record<string, unknown> = Record<string, unknown>,
  PKType extends PrimaryKeyType = PrimaryKeyType
> {
  primaryKey?: PrimaryKeyDefinition<PKType>;
  keys: { [Name in keyof Keys]-?: KeyDefinition } & Record<string, KeyDefinition>;
  indexes?: MultiKeyIndexDefinition[];
  version?: number;
  /** Whether to maintain automatic `created_at` and `updated_at` timestamps. Defaults to `true`. Set `false` for lean key-value schemas. */
  timestamps?: boolean;
  /** Backward-compatible alias for keys */
  columns?: { [Name in keyof Keys]-?: KeyDefinition } & Record<string, KeyDefinition>;
}

/** Unified TableSchema compatible with both MultiKeySchema and legacy column schemas. */
export interface TableSchema<Columns extends Record<string, unknown> = Record<string, unknown>> {
  primaryKey?: PrimaryKeyDefinition;
  columns: { [Name in keyof Columns]-?: KeyDefinition } & Record<string, KeyDefinition>;
  keys?: { [Name in keyof Columns]-?: KeyDefinition } & Record<string, KeyDefinition>;
  indexes?: TableIndexDefinition[];
  version?: number;
  /** Whether to maintain automatic `created_at` and `updated_at` timestamps. Defaults to `true`. Set `false` for lean key-value schemas. */
  timestamps?: boolean;
}

export interface PhysicalRecord<
  Columns extends Record<string, unknown> = Record<string, unknown>,
  Value = unknown,
  PK = string | number
> {
  key: PK;
  columns: Partial<Columns>;
  keys?: Partial<Columns>;
  value: Value;
}


// Type inference utilities
export type InferKeyType<T extends KeyType> =
  T extends "string" ? string :
  T extends "integer" ? number :
  T extends "number" ? number :
  T extends "boolean" ? boolean :
  T extends "json" ? JsonValue :
  never;

export type InferPrimaryKeyType<T extends PrimaryKeyType | undefined> =
  T extends "integer" ? number : string;

export type InferKeysRecord<T extends Record<string, KeyDefinition>> = {
  [K in keyof T]: T[K]["nullable"] extends true
    ? InferKeyType<T[K]["type"]> | null | undefined
    : InferKeyType<T[K]["type"]>;
};

export type InferSchemaColumns<S> =
  S extends MultiKeySchema<infer K, any> ? K :
  S extends TableSchema<infer C> ? C :
  Record<string, unknown>;

/**
 * Single-source-of-truth schema builder that preserves TypeScript literal types
 * so `db.schemaTable(name, schema)` infers typed `Columns` automatically.
 */
export function defineSchema<
  const Keys extends Record<string, KeyDefinition>,
  const PK extends PrimaryKeyDefinition | undefined = undefined,
>(definition: {
  primaryKey?: PK;
  keys: Keys;
  indexes?: MultiKeyIndexDefinition[];
  version?: number;
  timestamps?: boolean;
}): MultiKeySchema<
  InferKeysRecord<Keys>,
  PK extends PrimaryKeyDefinition<infer P> ? P : PrimaryKeyType
> {
  return definition as any;
}

const IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/;
const CORE_RESERVED = new Set([
  "value",
  "expires_at",
  "_id",
  "__proto__",
  "constructor",
  "prototype",
]);

const TIMESTAMP_RESERVED = new Set([
  "created_at",
  "updated_at",
]);

function isReserved(name: string, timestamps = true): boolean {
  const lower = name.toLowerCase();
  if (CORE_RESERVED.has(lower)) return true;
  if (timestamps && TIMESTAMP_RESERVED.has(lower)) return true;
  return false;
}

export interface NormalizedSchema {
  primaryKey: { name: string; type: PrimaryKeyType };
  keys: Record<string, KeyDefinition>;
  columns: Record<string, KeyDefinition>;
  indexes: Array<{ name?: string; keys: string[]; columns: string[]; unique?: boolean }>;
  version: number;
  timestamps: boolean;
}

/**
 * Normalize any TableSchema or MultiKeySchema into a canonical representation
 * where primaryKey, keys, and columns are guaranteed to be populated.
 */
export function normalizeTableSchema(schema: TableSchema | MultiKeySchema): NormalizedSchema {
  const pkName = schema.primaryKey?.name ?? "key";
  const pkType: PrimaryKeyType = schema.primaryKey?.type ?? "string";
  const rawKeys = schema.keys ?? schema.columns ?? {};
  const clonedKeys: Record<string, KeyDefinition> = { ...rawKeys };

  const indexes = (schema.indexes ?? []).map((idx) => {
    const cols = idx.keys ?? idx.columns ?? [];
    return {
      name: idx.name,
      keys: [...cols],
      columns: [...cols],
      unique: idx.unique,
    };
  });

  return {
    primaryKey: { name: pkName, type: pkType },
    keys: clonedKeys,
    columns: clonedKeys,
    indexes,
    version: schema.version ?? 1,
    timestamps: schema.timestamps !== false,
  };
}

export function validateMultiKeySchema(schema: TableSchema | MultiKeySchema): void {
  const pkName = schema.primaryKey?.name ?? "key";
  const pkType = schema.primaryKey?.type ?? "string";
  const timestamps = schema.timestamps !== false;

  if (!IDENTIFIER.test(pkName)) {
    throw new KvdbSchemaError(`Invalid primary key name: ${pkName}`);
  }
  if (isReserved(pkName, timestamps)) {
    throw new KvdbSchemaError(`Primary key cannot use reserved word: ${pkName}`);
  }
  if (pkType !== "string" && pkType !== "integer") {
    throw new KvdbSchemaError(`Invalid primary key type: ${pkType}. Allowed: "string" | "integer"`);
  }

  const keys = schema.keys ?? schema.columns ?? {};

  if (Object.hasOwn(keys, pkName)) {
    throw new KvdbSchemaError(`Primary key "${pkName}" cannot also be declared in secondary keys`);
  }

  for (const [name, definition] of Object.entries(keys)) {
    if (!IDENTIFIER.test(name)) {
      throw new KvdbSchemaError(`Invalid key name: ${name}`);
    }
    if (isReserved(name, timestamps)) {
      if (TIMESTAMP_RESERVED.has(name.toLowerCase())) {
        throw new KvdbSchemaError(
          `Key name cannot use reserved word: "${name}". Built-in timestamp columns (${name}) are automatically maintained. To define a custom "${name}" column or omit automatic timestamps, set \`timestamps: false\` on the schema.`
        );
      }
      throw new KvdbSchemaError(`Key name cannot use reserved word: ${name}`);
    }
    if (!["string", "integer", "number", "boolean", "json"].includes(definition.type)) {
      throw new KvdbSchemaError(`Invalid key type for ${name}: ${definition.type}`);
    }
    if (definition.default !== undefined) {
      if (!matchesType(definition.default, definition.type)) {
        if (!(definition.nullable && definition.default === null)) {
          throw new KvdbSchemaError(`Default value for "${name}" does not match type "${definition.type}"`);
        }
      }
    }
    if (typeof definition.index === "object" && definition.index !== null) {
      if (definition.index.name !== undefined && !IDENTIFIER.test(definition.index.name)) {
        throw new KvdbSchemaError(`Invalid index name for "${name}": ${definition.index.name}`);
      }
    }
    if (definition.path !== undefined) {
      parseKeyExtractPath(definition.path, name);
    }
  }

  for (const index of schema.indexes ?? []) {
    const cols = index.keys ?? index.columns ?? [];
    if (!cols.length) {
      throw new KvdbSchemaError("Index must contain at least one key");
    }
    for (const key of cols) {
      if (key !== pkName && !Object.hasOwn(keys, key)) {
        throw new KvdbSchemaError(`Index references unknown key: ${key}`);
      }
    }
    if (index.name !== undefined && !IDENTIFIER.test(index.name)) {
      throw new KvdbSchemaError(`Invalid index name: ${index.name}`);
    }
  }
}

/** Backward-compatible alias for validateMultiKeySchema. */
export const validateTableSchema = validateMultiKeySchema;

function canonicalizeSchemaValue(value: unknown): unknown {
  if (value === null || typeof value !== "object") return value;
  if (Array.isArray(value)) return value.map(canonicalizeSchemaValue);
  const out: Record<string, unknown> = {};
  for (const k of Object.keys(value as Record<string, unknown>).sort()) {
    const v = (value as Record<string, unknown>)[k];
    if (v !== undefined) {
      out[k] = canonicalizeSchemaValue(v);
    }
  }
  return out;
}

export function schemasEqual(left: TableSchema | MultiKeySchema, right: TableSchema | MultiKeySchema): boolean {
  const normLeft = normalizeTableSchema(left);
  const normRight = normalizeTableSchema(right);
  return JSON.stringify(canonicalizeSchemaValue(normLeft)) === JSON.stringify(canonicalizeSchemaValue(normRight));
}

export function validateKeyValues(
  schema: TableSchema | MultiKeySchema,
  keys: Record<string, unknown> | undefined,
): Record<string, unknown> {
  const input = keys ?? {};
  const schemaKeys = schema.keys ?? schema.columns ?? {};

  const cleanResult: Record<string, unknown> = {};

  for (const key of Object.keys(input)) {
    if (!Object.prototype.hasOwnProperty.call(schemaKeys, key)) {
      throw new KvdbSchemaError(`Unknown key: ${key}`);
    }
  }

  for (const [name, definition] of Object.entries(schemaKeys)) {
    const value = Object.hasOwn(input, name) ? input[name] : undefined;
    if (value === undefined) {
      if (definition.nullable === false && definition.default === undefined) {
        throw new KvdbSchemaError(`Required key is missing: ${name}`);
      }
      continue;
    }
    if (value === null) {
      if (definition.nullable !== true) {
        throw new KvdbSchemaError(`Key "${name}" is not nullable`);
      }
      cleanResult[name] = null;
      continue;
    }
    if (!matchesType(value, definition.type)) {
      throw new KvdbSchemaError(`Invalid value for key "${name}" (expected ${definition.type}, got ${typeof value})`);
    }
    if (definition.type === "json") {
      try {
        serializeFast(value);
      } catch (cause) {
        throw new KvdbSchemaError(
          `Invalid JSON value for key "${name}": ${(cause as Error).message}`,
        );
      }
    }
    cleanResult[name] = value;
  }

  return cleanResult;
}

/** Backward-compatible alias for validateKeyValues. */
export const validateColumnValues = validateKeyValues;

interface CompiledKeyExtractor {
  name: string;
  segments: readonly string[];
}

const PATH_SEGMENT_RE = /^[A-Za-z0-9_-][A-Za-z0-9_$-]*$/;
const PROTO_POLLUTION_KEYS = new Set(["__proto__", "constructor", "prototype"]);
const compiledExtractorCache = new WeakMap<object, readonly CompiledKeyExtractor[]>();

function parseKeyExtractPath(path: string, keyName: string): readonly string[] {
  if (typeof path !== "string" || path.trim().length === 0) {
    throw new KvdbSchemaError(`Key "${keyName}" path must be a non-empty string`);
  }
  const parts = path.split(".");
  for (const seg of parts) {
    if (!seg || PROTO_POLLUTION_KEYS.has(seg) || !PATH_SEGMENT_RE.test(seg)) {
      throw new KvdbSchemaError(`Invalid extraction path "${path}" for key "${keyName}"`);
    }
  }
  return parts;
}

function getKeyExtractors(schema: TableSchema | MultiKeySchema): readonly CompiledKeyExtractor[] {
  let cached = compiledExtractorCache.get(schema);
  if (!cached) {
    const schemaKeys = schema.keys ?? schema.columns ?? {};
    cached = Object.entries(schemaKeys).map(([name, def]) => ({
      name,
      segments: def.path !== undefined ? parseKeyExtractPath(def.path, name) : [name],
    }));
    compiledExtractorCache.set(schema, cached);
  }
  return cached;
}

function readExtractPath(value: unknown, segments: readonly string[]): unknown {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return undefined;
  }
  if (segments.length === 1) {
    const seg = segments[0]!;
    return Object.hasOwn(value, seg) ? (value as Record<string, unknown>)[seg] : undefined;
  }
  let curr: unknown = value;
  for (let i = 0; i < segments.length; i++) {
    if (curr === null || typeof curr !== "object") return undefined;
    const seg = segments[i]!;
    if (Array.isArray(curr)) {
      const idx = Number(seg);
      if (!Number.isSafeInteger(idx) || idx < 0 || idx >= curr.length) return undefined;
      curr = curr[idx];
    } else {
      if (!Object.hasOwn(curr, seg)) return undefined;
      curr = (curr as Record<string, unknown>)[seg];
    }
  }
  return curr;
}

/**
 * Resolve secondary keys for write operations (`set`, `setMany`, `insert`, `setIfAbsent`):
 * explicit `options.keys` always wins; missing keys are extracted O(1) from `value` when `autoSync` is enabled.
 */
export function resolveSchemaKeysForSet(
  schema: TableSchema | MultiKeySchema,
  value: unknown,
  explicitKeys?: Record<string, unknown>,
  autoSync: boolean = true,
  fallbackValue?: unknown,
): Record<string, unknown> | undefined {
  if (!autoSync) return explicitKeys;
  const extractors = getKeyExtractors(schema);
  if (extractors.length === 0) return explicitKeys;

  const out: Record<string, unknown> = explicitKeys ? { ...explicitKeys } : {};
  let hasAny = explicitKeys !== undefined;

  for (let i = 0; i < extractors.length; i++) {
    const ext = extractors[i]!;
    if (explicitKeys && Object.hasOwn(explicitKeys, ext.name)) {
      continue;
    }
    let extracted = readExtractPath(value, ext.segments);
    if (extracted === undefined && fallbackValue !== undefined && fallbackValue !== value) {
      extracted = readExtractPath(fallbackValue, ext.segments);
    }
    if (extracted !== undefined) {
      out[ext.name] = extracted;
      hasAny = true;
    }
  }

  return hasAny ? out : undefined;
}

/**
 * Resolve secondary keys for update operations (`update`, `patch`, `updateMany`, `updateWhere`):
 * preserves existing independent columns, updates keys present in updated `value`, and gives explicit `options.keys` top priority.
 */
export function resolveSchemaKeysForUpdate(
  schema: TableSchema | MultiKeySchema,
  writtenValue: unknown,
  existingColumns?: Record<string, unknown>,
  explicitKeys?: Record<string, unknown>,
  autoSync: boolean = true,
): Record<string, unknown> | undefined {
  const extractors = getKeyExtractors(schema);
  if (!autoSync) {
    if (!explicitKeys) return undefined;
    return { ...(existingColumns ?? {}), ...explicitKeys };
  }

  const out: Record<string, unknown> = existingColumns ? { ...existingColumns } : {};
  let changed = explicitKeys !== undefined;

  for (let i = 0; i < extractors.length; i++) {
    const ext = extractors[i]!;
    if (explicitKeys && Object.hasOwn(explicitKeys, ext.name)) {
      continue;
    }
    const extracted = readExtractPath(writtenValue, ext.segments);
    if (extracted !== undefined && !schemaColumnValuesEqual(out[ext.name], extracted)) {
      out[ext.name] = extracted;
      changed = true;
    }
  }

  if (explicitKeys) {
    for (const [k, v] of Object.entries(explicitKeys)) {
      out[k] = v;
    }
  }

  return changed ? out : undefined;
}

/**
 * Evolves an existing schema by adding a new secondary key.
 * - Throws KvdbSchemaError if the key name is invalid, reserved, or conflicts with the primary key.
 * - Idempotent: if a key with the exact same definition already exists, returns the original schema unchanged.
 * - If a key with the same name exists with a different definition, throws KvdbSchemaError.
 * - Increments version number on successful addition.
 */
export function evolveSchemaAddKey(
  schema: TableSchema | MultiKeySchema,
  name: string,
  definition: KeyDefinition,
): NormalizedSchema {
  const norm = normalizeTableSchema(schema);

  if (!IDENTIFIER.test(name)) {
    throw new KvdbSchemaError(`Invalid key name: ${name}`);
  }
  if (isReserved(name, norm.timestamps)) {
    throw new KvdbSchemaError(`Key name cannot use reserved word: ${name}`);
  }
  if (typeof definition.index === "object" && definition.index !== null) {
    if (definition.index.name !== undefined && !IDENTIFIER.test(definition.index.name)) {
      throw new KvdbSchemaError(`Invalid index name for "${name}": ${definition.index.name}`);
    }
  }
  if (definition.path !== undefined) {
    parseKeyExtractPath(definition.path, name);
  }
  if (name === norm.primaryKey.name) {
    throw new KvdbSchemaError(`Key "${name}" conflicts with primary key name`);
  }
  if (definition.nullable === false && definition.default === undefined) {
    throw new KvdbSchemaError(
      `Cannot add required key "${name}" without a default value during schema evolution`,
    );
  }
  if (!["string", "integer", "number", "boolean", "json"].includes(definition.type)) {
    throw new KvdbSchemaError(`Invalid key type for ${name}: ${definition.type}`);
  }
  if (definition.default !== undefined) {
    if (!matchesType(definition.default, definition.type)) {
      if (!(definition.nullable && definition.default === null)) {
        throw new KvdbSchemaError(`Default value for "${name}" does not match type "${definition.type}"`);
      }
    }
  }

  const existing = Object.hasOwn(norm.keys, name) ? norm.keys[name] : undefined;
  if (existing) {
    if (JSON.stringify(canonicalizeSchemaValue(existing)) === JSON.stringify(canonicalizeSchemaValue(definition))) {
      return norm;
    }
    throw new KvdbSchemaError(
      `Cannot add key "${name}": already exists with conflicting definition (${JSON.stringify(existing)} vs ${JSON.stringify(definition)})`,
    );
  }

  const updatedKeys = { ...norm.keys, [name]: definition };
  const updatedIndexes = [...norm.indexes];

  if (definition.index) {
    const idxOptions = typeof definition.index === "object" ? definition.index : {};
    const idxName = idxOptions.name ?? `${name}_idx`;
    updatedIndexes.push({
      name: idxName,
      keys: [name],
      columns: [name],
      unique: idxOptions.unique,
    });
  }

  return {
    primaryKey: norm.primaryKey,
    keys: updatedKeys,
    columns: updatedKeys,
    indexes: updatedIndexes,
    version: norm.version + 1,
    timestamps: norm.timestamps,
  };
}

/**
 * Evolves an existing schema by adding a compound or secondary index.
 * - Idempotent: if an index with identical keys/columns exists, returns the original schema.
 * - Increments version number on successful addition.
 */
export function evolveSchemaAddIndex(
  schema: TableSchema | MultiKeySchema,
  index: TableIndexDefinition | MultiKeyIndexDefinition,
): NormalizedSchema {
  const norm = normalizeTableSchema(schema);
  const cols = index.keys ?? index.columns ?? [];

  if (!cols.length) {
    throw new KvdbSchemaError("Index must contain at least one key");
  }
  for (const key of cols) {
    if (key !== norm.primaryKey.name && !Object.hasOwn(norm.keys, key)) {
      throw new KvdbSchemaError(`Index references unknown key: ${key}`);
    }
  }
  if (index.name !== undefined && !IDENTIFIER.test(index.name)) {
    throw new KvdbSchemaError(`Invalid index name: ${index.name}`);
  }

  const resolvedName = index.name ?? (index.unique ? `${cols.join("_")}_uniq_idx` : `${cols.join("_")}_idx`);
  const existing = norm.indexes.find(
    (idx) => idx.keys.join(",") === cols.join(",") && Boolean(idx.unique) === Boolean(index.unique),
  );
  if (existing) {
    return norm;
  }
  const nameConflict = norm.indexes.find((idx) => idx.name === resolvedName);
  if (nameConflict) {
    throw new KvdbSchemaError(
      `Index name "${resolvedName}" already exists on columns [${nameConflict.keys.join(", ")}]`,
    );
  }

  const newIndex = {
    name: resolvedName,
    keys: cols,
    columns: cols,
    unique: index.unique,
  };

  return {
    primaryKey: norm.primaryKey,
    keys: norm.keys,
    columns: norm.columns,
    indexes: [...norm.indexes, newIndex],
    version: norm.version + 1,
    timestamps: norm.timestamps,
  };
}

function schemaColumnValuesEqual(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true;
  if (typeof a === "object" && a !== null && typeof b === "object" && b !== null) {
    try {
      return stableStringify(a) === stableStringify(b);
    } catch {
      return false;
    }
  }
  return false;
}

function matchesType(value: unknown, type: KeyType): boolean {
  if (type === "string") return typeof value === "string";
  if (type === "integer") return typeof value === "number" && Number.isSafeInteger(value);
  if (type === "number") return typeof value === "number" && Number.isFinite(value);
  if (type === "boolean") return typeof value === "boolean";
  if (value === undefined) return false;
  if (typeof value === "number") return Number.isFinite(value);
  if (typeof value === "function" || typeof value === "symbol" || typeof value === "bigint") {
    return false;
  }
  return true;
}

