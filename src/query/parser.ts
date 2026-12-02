// Query parser — Mongo-style query document -> backend-agnostic AST.
//
// This is the ONLY place that interprets the user's query shape. Backends never
// see the raw document; they receive a QueryNode (query/ast.ts) and lower it.
//
// Supported (v1, see docs/SPEC.md §6.2):
//   field: value                      -> $eq
//   field: { $gt: x, $lte: y, ... }   -> AND of comparisons
//   field: { $exists: true|false }    -> exists
//   field: { $elemMatch: { ... } }    -> elemMatch
//   $and/$or/$nor: [ {...}, {...} ]   -> logical
//   $not: { ...sub-where }            -> negation
//
// Dotted paths address nested objects; a purely-numeric segment is an array index.

import type {
  CompareOp,
  FieldPath,
  PathSegment,
  QueryNode,
  FindOptions,
  SortSpec,
  SortValueType,
} from "./ast.js";
import type { JsonValue } from "../types/json.js";
import { KvdbQueryError } from "../core/errors.js";

const COMPARE_OPS: ReadonlySet<string> = new Set([
  "$eq",
  "$ne",
  "$gt",
  "$gte",
  "$lt",
  "$lte",
  "$in",
  "$nin",
  "$startsWith",
  "$contains",
  "$like",
  "$all",
  "$size",
]);

const VALID_PATH_SEGMENT = /^[A-Za-z0-9_$-]+$/;
const COLUMN_IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/;
const MAX_QUERY_DEPTH = 64;
const MAX_IN_OPERANDS = 10_000;
const DANGEROUS_PATH_SEGMENTS: ReadonlySet<string> = new Set([
  "__proto__",
  "constructor",
  "prototype",
]);

function assertSafePlainObject(label: string, value: unknown): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new KvdbQueryError(`${label} expects a plain object`);
  }
  return value as Record<string, unknown>;
}

/** Parse a dotted path string into a FieldPath. */
export function parsePath(source: string): FieldPath {
  if (source.length === 0) {
    throw new KvdbQueryError("Empty field path");
  }
  const segments: PathSegment[] = source.split(".").map((part) => {
    if (part.length === 0) {
      throw new KvdbQueryError(`Empty segment in path "${source}"`);
    }
    if (DANGEROUS_PATH_SEGMENTS.has(part)) {
      throw new KvdbQueryError(`Invalid path segment "${part}": prototype pollution prevention`);
    }
    if (/^\d+$/.test(part)) {
      const index = Number(part);
      if (!Number.isSafeInteger(index)) {
        throw new KvdbQueryError(`Array index too large in path "${source}"`);
      }
      return { index };
    }
    if (!VALID_PATH_SEGMENT.test(part)) {
      throw new KvdbQueryError(`Invalid characters in field path segment "${part}"`);
    }
    return { key: part };
  });
  return { segments, source };
}

/** Parse a `where` document into a QueryNode. */
export function parseWhere(where: Record<string, unknown> | undefined, depth = 0): QueryNode {
  if (depth > MAX_QUERY_DEPTH) {
    throw new KvdbQueryError(`Maximum query nesting depth of ${MAX_QUERY_DEPTH} exceeded`);
  }
  if (where === undefined) {
    return { kind: "true" };
  }
  const obj = assertSafePlainObject("where", where);
  const keys = Object.keys(obj);
  if (keys.length === 0) {
    return { kind: "true" };
  }
  for (const key of keys) {
    if (DANGEROUS_PATH_SEGMENTS.has(key)) {
      throw new KvdbQueryError(`Invalid query key "${key}": prototype pollution prevention`);
    }
  }
  const children = Object.entries(obj).map(([key, value]) => parseEntry(key, value, depth));
  return children.length === 1 ? children[0]! : { kind: "and", children };
}

import type { TableSchema, MultiKeySchema } from "../core/table-schema.js";

function extractKnownColumns(schema?: TableSchema | MultiKeySchema | Set<string>): Set<string> {
  if (!schema) return new Set();
  if (schema instanceof Set) return schema;
  const cols = new Set<string>();
  if (schema.primaryKey?.name) cols.add(schema.primaryKey.name);
  if (schema.keys) {
    for (const k of Object.keys(schema.keys)) cols.add(k);
  }
  if (schema.columns) {
    for (const k of Object.keys(schema.columns)) cols.add(k);
  }
  return cols;
}

export function parseSchemaWhere(
  where: Record<string, unknown> | undefined,
  knownSchema?: TableSchema | MultiKeySchema | Set<string>,
): QueryNode {
  if (where === undefined) return { kind: "true" };
  const obj = assertSafePlainObject("where", where);
  if (Object.keys(obj).length === 0) return { kind: "true" };
  const knownCols = extractKnownColumns(knownSchema);
  return parseSchemaWhereNode(obj, knownCols, 0);
}

function parseSchemaWhereNode(
  where: Record<string, unknown>,
  knownCols: Set<string>,
  depth: number,
): QueryNode {
  if (depth > MAX_QUERY_DEPTH) {
    throw new KvdbQueryError(`Maximum query nesting depth of ${MAX_QUERY_DEPTH} exceeded`);
  }
  const parts: QueryNode[] = [];
  for (const [key, value] of Object.entries(where)) {
    if (DANGEROUS_PATH_SEGMENTS.has(key)) {
      throw new KvdbQueryError(`Invalid query key "${key}": prototype pollution prevention`);
    }
    switch (key) {
      case "$and":
        parts.push({ kind: "and", children: parseSchemaBranchList(key, value, knownCols, depth + 1) });
        break;
      case "$or":
        parts.push({ kind: "or", children: parseSchemaBranchList(key, value, knownCols, depth + 1) });
        break;
      case "$nor":
        parts.push({ kind: "nor", children: parseSchemaBranchList(key, value, knownCols, depth + 1) });
        break;
      case "$not":
        parts.push({ kind: "not", child: parseSchemaWhereNode(asObject(key, value), knownCols, depth + 1) });
        break;
      case "columns": {
        const colObj = assertSafePlainObject("columns where", value);
        const colNodes = Object.entries(colObj).map(([colKey, colVal]) => parseColumnField(colKey, colVal, depth));
        if (colNodes.length) parts.push(colNodes.length === 1 ? colNodes[0]! : { kind: "and", children: colNodes });
        break;
      }
      case "value": {
        const valObj = assertSafePlainObject("value where", value);
        const valNodes = Object.entries(valObj).map(([valKey, valVal]) =>
          parseField({ ...parsePath(valKey), sourceKind: "value" }, valVal, depth)
        );
        if (valNodes.length) parts.push(valNodes.length === 1 ? valNodes[0]! : { kind: "and", children: valNodes });
        break;
      }
      default: {
        if (key.startsWith("$")) {
          throw new KvdbQueryError(`Unknown top-level operator "${key}"`);
        }
        const root = key.split(".")[0]!;
        if (knownCols.has(root)) {
          parts.push(parseColumnField(key, value, depth));
        } else {
          parts.push(parseField({ ...parsePath(key), sourceKind: "value" }, value, depth));
        }
        break;
      }
    }
  }
  return parts.length === 0 ? { kind: "true" } : parts.length === 1 ? parts[0]! : { kind: "and", children: parts };
}

function parseSchemaBranchList(
  op: string,
  value: unknown,
  knownCols: Set<string>,
  depth: number,
): QueryNode[] {
  if (!Array.isArray(value)) throw new KvdbQueryError(`${op} expects an array`);
  return value.map((branch) => parseSchemaWhereNode(asObject(op, branch), knownCols, depth));
}

export function parseColumnField(key: string, value: unknown, depth = 0): QueryNode {
  if (key.length === 0) {
    throw new KvdbQueryError("Empty column field path");
  }
  const parts = key.split(".");
  const colName = parts[0]!;
  if (DANGEROUS_PATH_SEGMENTS.has(colName)) {
    throw new KvdbQueryError(`Invalid column name "${colName}": prototype pollution prevention`);
  }
  if (!COLUMN_IDENTIFIER.test(colName)) {
    throw new KvdbQueryError(`Invalid column name in field path "${key}"`);
  }
  const subSegments: PathSegment[] = parts.slice(1).map((part) => {
    if (part.length === 0) {
      throw new KvdbQueryError(`Empty segment in path "${key}"`);
    }
    if (DANGEROUS_PATH_SEGMENTS.has(part)) {
      throw new KvdbQueryError(`Invalid path segment "${part}": prototype pollution prevention`);
    }
    if (/^\d+$/.test(part)) {
      const index = Number(part);
      if (!Number.isSafeInteger(index)) {
        throw new KvdbQueryError(`Array index too large in path "${key}"`);
      }
      return { index };
    }
    if (!VALID_PATH_SEGMENT.test(part)) {
      throw new KvdbQueryError(`Invalid characters in field path segment "${part}"`);
    }
    return { key: part };
  });
  const path: FieldPath = {
    source: colName,
    sourceKind: "column",
    segments: subSegments,
  };
  return parseField(path, value, depth);
}

function parseEntry(key: string, value: unknown, depth: number): QueryNode {
  switch (key) {
    case "$and":
      return { kind: "and", children: parseBranchList(key, value, depth + 1) };
    case "$or":
      return { kind: "or", children: parseBranchList(key, value, depth + 1) };
    case "$nor":
      return { kind: "nor", children: parseBranchList(key, value, depth + 1) };
    case "$not":
      return { kind: "not", child: parseWhere(asObject(key, value), depth + 1) };
    default:
      if (key.startsWith("$")) {
        throw new KvdbQueryError(`Unknown top-level operator "${key}"`);
      }
      return parseField(parsePath(key), value, depth);
  }
}

function parseField(path: FieldPath, value: unknown, depth = 0): QueryNode {
  if (depth > MAX_QUERY_DEPTH) {
    throw new KvdbQueryError(`Maximum query nesting depth of ${MAX_QUERY_DEPTH} exceeded`);
  }
  // A plain value (not an operator object) is an equality match.
  if (!isOperatorObject(value)) {
    return { kind: "cmp", op: "$eq", path, value: value as JsonValue };
  }

  const conditions: QueryNode[] = [];
  for (const [op, operand] of Object.entries(value as Record<string, unknown>)) {
    if (COMPARE_OPS.has(op)) {
      if (op === "$in" || op === "$nin" || op === "$all") {
        if (!Array.isArray(operand)) {
          throw new KvdbQueryError(`${op} expects an array at "${path.source}"`);
        }
        if (operand.length > MAX_IN_OPERANDS) {
          throw new KvdbQueryError(`${op} exceeds maximum of ${MAX_IN_OPERANDS} elements at "${path.source}"`);
        }
      } else if (op === "$size") {
        if (typeof operand !== "number" || !Number.isSafeInteger(operand) || operand < 0) {
          throw new KvdbQueryError(`${op} expects a non-negative safe integer at "${path.source}"`);
        }
      } else if (op === "$startsWith" || op === "$contains" || op === "$like") {
        if (typeof operand !== "string") {
          throw new KvdbQueryError(`${op} expects a string at "${path.source}"`);
        }
      }
      conditions.push({ kind: "cmp", op: op as CompareOp, path, value: operand as JsonValue });
    } else if (op === "$exists") {
      if (typeof operand !== "boolean") {
        throw new KvdbQueryError(`$exists expects a boolean at "${path.source}"`);
      }
      conditions.push({ kind: "exists", path, value: operand });
    } else if (op === "$elemMatch") {
      conditions.push({
        kind: "elemMatch",
        path,
        child: parseWhere(asObject(op, operand), depth + 1),
      });
    } else {
      throw new KvdbQueryError(`Unknown operator "${op}" at "${path.source}"`);
    }
  }
  return conditions.length === 1 ? conditions[0]! : { kind: "and", children: conditions };
}

/** An object whose keys are all operators ($-prefixed). A plain object value is $eq. */
function isOperatorObject(value: unknown): boolean {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const keys = Object.keys(value);
  return keys.length > 0 && keys.every((k) => k.startsWith("$"));
}

function parseBranchList(op: string, value: unknown, depth: number): QueryNode[] {
  if (!Array.isArray(value)) {
    throw new KvdbQueryError(`${op} expects an array`);
  }
  return value.map((branch) => parseWhere(asObject(op, branch), depth));
}

function asObject(op: string, value: unknown): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new KvdbQueryError(`${op} expects an object`);
  }
  return value as Record<string, unknown>;
}

/** Parse sort specs from the user query into AST SortSpecs. */
export function parseSort(
  sort: { path: string; direction?: "asc" | "desc"; type?: SortValueType }[] | undefined,
  knownSchema?: TableSchema | MultiKeySchema | Set<string>,
): SortSpec[] | undefined {
  if (sort === undefined) return undefined;
  if (!Array.isArray(sort)) {
    throw new KvdbQueryError("sort expects an array");
  }
  const knownCols = extractKnownColumns(knownSchema);
  return sort.map((spec) => {
    if (!spec || typeof spec !== "object" || typeof spec.path !== "string") {
      throw new KvdbQueryError("Each sort item expects an object with a string path");
    }
    if (spec.direction !== undefined && spec.direction !== "asc" && spec.direction !== "desc") {
      throw new KvdbQueryError(`Invalid sort direction: ${JSON.stringify(spec.direction)}`);
    }
    if (
      spec.type !== undefined &&
      spec.type !== "string" &&
      spec.type !== "number" &&
      spec.type !== "boolean"
    ) {
      throw new KvdbQueryError(`Invalid sort type: ${JSON.stringify(spec.type)}`);
    }
    const root = spec.path.split(".")[0]!;
    let path: FieldPath;
    if (knownCols.has(root)) {
      const parts = spec.path.split(".");
      if (DANGEROUS_PATH_SEGMENTS.has(root) || !COLUMN_IDENTIFIER.test(root)) {
        throw new KvdbQueryError(`Invalid column name in sort path "${spec.path}"`);
      }
      path = {
        source: parts[0]!,
        sourceKind: "column",
        segments: parts.slice(1).map((part) => {
          if (part.length === 0) {
            throw new KvdbQueryError(`Empty segment in sort path "${spec.path}"`);
          }
          if (DANGEROUS_PATH_SEGMENTS.has(part)) {
            throw new KvdbQueryError(`Invalid path segment "${part}": prototype pollution prevention`);
          }
          if (/^\d+$/.test(part)) {
            const index = Number(part);
            if (!Number.isSafeInteger(index)) {
              throw new KvdbQueryError(`Array index too large in sort path "${spec.path}"`);
            }
            return { index };
          }
          if (!VALID_PATH_SEGMENT.test(part)) {
            throw new KvdbQueryError(`Invalid characters in sort path segment "${part}"`);
          }
          return { key: part };
        }),
      };
    } else {
      path = parsePath(spec.path);
    }
    return spec.type !== undefined
      ? { path, direction: spec.direction ?? "asc", type: spec.type }
      : { path, direction: spec.direction ?? "asc" };
  });
}

/** Build FindOptions from the user-facing query document. */
export function parseFindOptions(
  query: {
    limit?: number;
    offset?: number;
    sort?: { path: string; direction?: "asc" | "desc"; type?: SortValueType }[];
    select?: string[];
    yieldEvery?: number;
  },
  knownSchema?: TableSchema | MultiKeySchema | Set<string>,
): FindOptions {
  if (query.limit !== undefined) {
    if (typeof query.limit !== "number" || !Number.isSafeInteger(query.limit) || query.limit < 0) {
      throw new KvdbQueryError(`Invalid query limit: expected non-negative safe integer, got ${query.limit}`);
    }
  }
  if (query.offset !== undefined) {
    if (typeof query.offset !== "number" || !Number.isSafeInteger(query.offset) || query.offset < 0) {
      throw new KvdbQueryError(`Invalid query offset: expected non-negative safe integer, got ${query.offset}`);
    }
  }
  if (query.yieldEvery !== undefined) {
    if (typeof query.yieldEvery !== "number" || !Number.isSafeInteger(query.yieldEvery) || query.yieldEvery < 1) {
      throw new KvdbQueryError(`Invalid query yieldEvery: expected positive safe integer, got ${query.yieldEvery}`);
    }
  }
  const opts: FindOptions = {
    limit: query.limit,
    offset: query.offset,
    sort: parseSort(query.sort, knownSchema),
  };
  if (query.select !== undefined) {
    if (!Array.isArray(query.select)) {
      throw new KvdbQueryError("Invalid query select: expected an array of field paths");
    }
    if (query.select.length > 0) {
      for (const s of query.select) parsePath(s);
      opts.select = [...query.select];
    }
  }
  if (query.yieldEvery !== undefined) {
    opts.yieldEvery = query.yieldEvery;
  }
  return opts;
}


