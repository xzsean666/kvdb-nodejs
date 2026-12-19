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

import type { TableSchema, MultiKeySchema } from "../core/table-schema.js";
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

const VALID_PATH_SEGMENT = /^[A-Za-z0-9_-][A-Za-z0-9_$-]*$/;
const COLUMN_IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/;
const MAX_QUERY_DEPTH = 64;
const MAX_PATH_LENGTH = 256;
const MAX_PATH_SEGMENTS = 32;
const MAX_LIKE_PATTERN_LENGTH = 1024;
const MAX_QUERY_WIDTH = 1000;
const MAX_TOTAL_NODES = 2000;
const MAX_SORT_FIELDS = 16;
const MAX_IN_OPERANDS = 10_000;
const MAX_SELECT_PATHS = 64;
const DANGEROUS_PATH_SEGMENTS: ReadonlySet<string> = new Set([
  "__proto__",
  "constructor",
  "prototype",
]);

interface ParseBudget {
  count: number;
}

function createBudget(): ParseBudget {
  return { count: 0 };
}

function consumeBudget(budget: ParseBudget): void {
  budget.count++;
  if (budget.count > MAX_TOTAL_NODES) {
    throw new KvdbQueryError(`Query exceeds maximum total node budget of ${MAX_TOTAL_NODES}`);
  }
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function validatePathSegment(part: string, source: string, label = "path"): PathSegment {
  if (part.length === 0) {
    throw new KvdbQueryError(`Empty segment in ${label} "${source}"`);
  }
  if (DANGEROUS_PATH_SEGMENTS.has(part)) {
    throw new KvdbQueryError(`Invalid path segment "${part}": prototype pollution prevention`);
  }
  if (/^\d+$/.test(part)) {
    const index = Number(part);
    if (!Number.isSafeInteger(index)) {
      throw new KvdbQueryError(`Array index too large in ${label} "${source}"`);
    }
    return { index };
  }
  if (!VALID_PATH_SEGMENT.test(part)) {
    throw new KvdbQueryError(`Invalid characters in ${label} segment "${part}"`);
  }
  return { key: part };
}

function assertSafeJsonOperand(
  value: unknown,
  label: string,
  seen = new WeakSet<object>(),
  depth = 0,
): void {
  if (depth > MAX_QUERY_DEPTH) {
    throw new KvdbQueryError(`Maximum query operand depth of ${MAX_QUERY_DEPTH} exceeded at "${label}"`);
  }
  if (value === null || value === undefined) return;
  const t = typeof value;
  if (t === "string" || t === "boolean") return;
  if (t === "number") {
    if (!Number.isFinite(value as number)) {
      throw new KvdbQueryError(`Non-finite number is not valid in query operand at "${label}"`);
    }
    return;
  }
  if (t === "bigint" || t === "function" || t === "symbol") {
    throw new KvdbQueryError(`Invalid ${t} in query operand at "${label}"`);
  }
  const obj = value as object;
  if (seen.has(obj)) {
    throw new KvdbQueryError(`Circular reference detected in query operand at "${label}"`);
  }
  if (Array.isArray(obj)) {
    if (obj.length > MAX_IN_OPERANDS) {
      throw new KvdbQueryError(`Array operand exceeds maximum of ${MAX_IN_OPERANDS} elements at "${label}"`);
    }
    seen.add(obj);
    try {
      for (let i = 0; i < obj.length; i++) {
        assertSafeJsonOperand(obj[i], `${label}[${i}]`, seen, depth + 1);
      }
    } finally {
      seen.delete(obj);
    }
    return;
  }
  const proto = Object.getPrototypeOf(obj);
  if (obj instanceof Date) {
    throw new KvdbQueryError(
      `Date objects are not valid JSON query operands at "${label}"; pass an ISO string using .toISOString() or epoch milliseconds using .getTime()`,
    );
  }
  if (proto !== Object.prototype && proto !== null) {
    throw new KvdbQueryError(`Unsupported non-plain object in query operand at "${label}"`);
  }
  seen.add(obj);
  try {
    const entries = Object.entries(obj as Record<string, unknown>);
    if (entries.length > MAX_QUERY_WIDTH) {
      throw new KvdbQueryError(`Object operand exceeds maximum width of ${MAX_QUERY_WIDTH} keys at "${label}"`);
    }
    for (const [k, v] of entries) {
      if (DANGEROUS_PATH_SEGMENTS.has(k)) {
        throw new KvdbQueryError(`Invalid operand key "${k}": prototype pollution prevention`);
      }
      assertSafeJsonOperand(v, `${label}.${k}`, seen, depth + 1);
    }
  } finally {
    seen.delete(obj);
  }
}

function assertSafePlainObject(label: string, value: unknown): Record<string, unknown> {
  if (!isPlainObject(value)) {
    throw new KvdbQueryError(`${label} expects a plain object`);
  }
  return value;
}

/** Parse a dotted path string into a FieldPath. */
export function parsePath(source: string): FieldPath {
  if (typeof source !== "string") {
    throw new KvdbQueryError("Field path must be a string");
  }
  if (source.length === 0) {
    throw new KvdbQueryError("Empty field path");
  }
  if (source.length > MAX_PATH_LENGTH) {
    throw new KvdbQueryError(
      `Field path exceeds maximum length of ${MAX_PATH_LENGTH} characters`,
    );
  }
  const parts = source.split(".");
  if (parts.length > MAX_PATH_SEGMENTS) {
    throw new KvdbQueryError(
      `Field path exceeds maximum of ${MAX_PATH_SEGMENTS} segments`,
    );
  }
  const segments: PathSegment[] = parts.map((part) => validatePathSegment(part, source, "path"));
  return { segments, source };
}

/** Parse a `where` document into a QueryNode. */
export function parseWhere(where: Record<string, unknown> | undefined, depth = 0): QueryNode {
  return parseWhereInternal(where, depth, createBudget());
}

function parseWhereInternal(
  where: Record<string, unknown> | undefined,
  depth: number,
  budget: ParseBudget,
): QueryNode {
  if (depth > MAX_QUERY_DEPTH) {
    throw new KvdbQueryError(`Maximum query nesting depth of ${MAX_QUERY_DEPTH} exceeded`);
  }
  consumeBudget(budget);
  if (where === undefined) {
    return { kind: "true" };
  }
  const obj = assertSafePlainObject("where", where);
  const entries = Object.entries(obj);
  if (entries.length === 0) {
    return { kind: "true" };
  }
  if (entries.length > MAX_QUERY_WIDTH) {
    throw new KvdbQueryError(`where exceeds maximum width of ${MAX_QUERY_WIDTH} keys`);
  }
  for (const [key] of entries) {
    if (DANGEROUS_PATH_SEGMENTS.has(key)) {
      throw new KvdbQueryError(`Invalid query key "${key}": prototype pollution prevention`);
    }
  }
  const children = entries.map(([key, value]) => parseEntry(key, value, depth, budget));
  return children.length === 1 ? children[0]! : { kind: "and", children };
}

function extractKnownColumns(schema?: TableSchema | MultiKeySchema | Set<string>): Set<string> {
  if (!schema) return new Set();
  if (schema instanceof Set) return schema;
  const cols = new Set<string>();
  if (schema.primaryKey?.name) cols.add(schema.primaryKey.name);
  if (schema.keys) {
    for (const k of Object.keys(schema.keys)) cols.add(k);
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
  return parseSchemaWhereNode(obj, knownCols, 0, createBudget());
}

function parseSchemaWhereNode(
  where: Record<string, unknown>,
  knownCols: Set<string>,
  depth: number,
  budget: ParseBudget,
): QueryNode {
  if (depth > MAX_QUERY_DEPTH) {
    throw new KvdbQueryError(`Maximum query nesting depth of ${MAX_QUERY_DEPTH} exceeded`);
  }
  consumeBudget(budget);
  const entries = Object.entries(where);
  if (entries.length > MAX_QUERY_WIDTH) {
    throw new KvdbQueryError(`where exceeds maximum width of ${MAX_QUERY_WIDTH} keys`);
  }
  const parts: QueryNode[] = [];
  for (const [key, value] of entries) {
    if (DANGEROUS_PATH_SEGMENTS.has(key)) {
      throw new KvdbQueryError(`Invalid query key "${key}": prototype pollution prevention`);
    }
    switch (key) {
      case "$and":
        parts.push({ kind: "and", children: parseSchemaBranchList(key, value, knownCols, depth + 1, budget) });
        break;
      case "$or":
        parts.push({ kind: "or", children: parseSchemaBranchList(key, value, knownCols, depth + 1, budget) });
        break;
      case "$nor":
        parts.push({ kind: "nor", children: parseSchemaBranchList(key, value, knownCols, depth + 1, budget) });
        break;
      case "$not":
        parts.push({ kind: "not", child: parseSchemaWhereNode(asObject(key, value), knownCols, depth + 1, budget) });
        break;
      case "keys": {
        if (knownCols.has(key)) {
          parts.push(parseColumnFieldInternal(key, value, depth, budget));
        } else if (isPlainObject(value) && !isOperatorObject(value)) {
          const colNodes = Object.entries(value).map(([colKey, colVal]) =>
            parseColumnFieldInternal(colKey, colVal, depth + 1, budget),
          );
          if (colNodes.length) parts.push(colNodes.length === 1 ? colNodes[0]! : { kind: "and", children: colNodes });
        } else {
          parts.push(parseField({ ...parsePath(key), sourceKind: "value" }, value, depth, budget));
        }
        break;
      }
      case "value": {
        if (isPlainObject(value) && !isOperatorObject(value)) {
          const valNodes = Object.entries(value).map(([valKey, valVal]) =>
            parseField({ ...parsePath(valKey), sourceKind: "value" }, valVal, depth + 1, budget),
          );
          if (valNodes.length) parts.push(valNodes.length === 1 ? valNodes[0]! : { kind: "and", children: valNodes });
        } else {
          parts.push(parseField({ ...parsePath(key), sourceKind: "value" }, value, depth, budget));
        }
        break;
      }
      default: {
        if (key.startsWith("$")) {
          throw new KvdbQueryError(`Unknown top-level operator "${key}"`);
        }
        const root = key.split(".")[0]!;
        if (knownCols.has(root)) {
          parts.push(parseColumnFieldInternal(key, value, depth, budget));
        } else {
          parts.push(parseField({ ...parsePath(key), sourceKind: "value" }, value, depth, budget));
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
  budget: ParseBudget,
): QueryNode[] {
  if (!Array.isArray(value)) throw new KvdbQueryError(`${op} expects an array`);
  if (value.length > MAX_QUERY_WIDTH) {
    throw new KvdbQueryError(`${op} exceeds maximum of ${MAX_QUERY_WIDTH} branches`);
  }
  return value.map((branch) => parseSchemaWhereNode(asObject(op, branch), knownCols, depth, budget));
}

export function parseColumnField(key: string, value: unknown, depth = 0): QueryNode {
  return parseColumnFieldInternal(key, value, depth, createBudget());
}

function parseColumnFieldInternal(
  key: string,
  value: unknown,
  depth: number,
  budget: ParseBudget,
): QueryNode {
  if (typeof key !== "string") {
    throw new KvdbQueryError("Column field path must be a string");
  }
  if (depth > MAX_QUERY_DEPTH) {
    throw new KvdbQueryError(`Maximum query nesting depth of ${MAX_QUERY_DEPTH} exceeded`);
  }
  if (key.length === 0) {
    throw new KvdbQueryError("Empty column field path");
  }
  if (key.length > MAX_PATH_LENGTH) {
    throw new KvdbQueryError(
      `Field path exceeds maximum length of ${MAX_PATH_LENGTH} characters`,
    );
  }
  const parts = key.split(".");
  if (parts.length > MAX_PATH_SEGMENTS) {
    throw new KvdbQueryError(
      `Field path exceeds maximum of ${MAX_PATH_SEGMENTS} segments`,
    );
  }
  const colName = parts[0]!;
  if (DANGEROUS_PATH_SEGMENTS.has(colName)) {
    throw new KvdbQueryError(`Invalid column name "${colName}": prototype pollution prevention`);
  }
  if (!COLUMN_IDENTIFIER.test(colName)) {
    throw new KvdbQueryError(`Invalid column name in field path "${key}"`);
  }
  const subSegments: PathSegment[] = parts
    .slice(1)
    .map((part) => validatePathSegment(part, key, "path"));
  const path: FieldPath = {
    source: colName,
    sourceKind: "column",
    segments: subSegments,
  };
  return parseField(path, value, depth, budget);
}

function parseEntry(key: string, value: unknown, depth: number, budget: ParseBudget): QueryNode {
  switch (key) {
    case "$and":
      return { kind: "and", children: parseBranchList(key, value, depth + 1, budget) };
    case "$or":
      return { kind: "or", children: parseBranchList(key, value, depth + 1, budget) };
    case "$nor":
      return { kind: "nor", children: parseBranchList(key, value, depth + 1, budget) };
    case "$not":
      return { kind: "not", child: parseWhereInternal(asObject(key, value), depth + 1, budget) };
    default:
      if (key.startsWith("$")) {
        throw new KvdbQueryError(`Unknown top-level operator "${key}"`);
      }
      return parseField(parsePath(key), value, depth, budget);
  }
}

function parseField(
  path: FieldPath,
  value: unknown,
  depth = 0,
  budget: ParseBudget = createBudget(),
): QueryNode {
  if (depth > MAX_QUERY_DEPTH) {
    throw new KvdbQueryError(`Maximum query nesting depth of ${MAX_QUERY_DEPTH} exceeded`);
  }
  consumeBudget(budget);
  // A plain value (not an operator object) is an equality match.
  if (!isOperatorObject(value)) {
    assertSafeJsonOperand(value, path.source);
    return { kind: "cmp", op: "$eq", path, value: value as JsonValue };
  }

  const conditions: QueryNode[] = [];
  for (const [op, operand] of Object.entries(value as Record<string, unknown>)) {
    consumeBudget(budget);
    if (COMPARE_OPS.has(op)) {
      if (op === "$in" || op === "$nin" || op === "$all") {
        if (!Array.isArray(operand)) {
          throw new KvdbQueryError(`${op} expects an array at "${path.source}"`);
        }
        if (operand.length > MAX_IN_OPERANDS) {
          throw new KvdbQueryError(`${op} exceeds maximum of ${MAX_IN_OPERANDS} elements at "${path.source}"`);
        }
        assertSafeJsonOperand(operand, path.source);
      } else if (op === "$size") {
        if (typeof operand !== "number" || !Number.isSafeInteger(operand) || operand < 0) {
          throw new KvdbQueryError(`${op} expects a non-negative safe integer at "${path.source}"`);
        }
      } else if (op === "$startsWith" || op === "$contains" || op === "$like") {
        if (typeof operand !== "string") {
          throw new KvdbQueryError(`${op} expects a string at "${path.source}"`);
        }
        if (op === "$like") {
          if (operand.length > MAX_LIKE_PATTERN_LENGTH) {
            throw new KvdbQueryError(
              `$like pattern exceeds maximum length of ${MAX_LIKE_PATTERN_LENGTH} characters at "${path.source}"`,
            );
          }
          const wildcardSegments = operand.split(/%+/).filter(Boolean).length;
          if (wildcardSegments > 12) {
            throw new KvdbQueryError(
              `$like pattern exceeds maximum of 12 wildcard segments at "${path.source}"`,
            );
          }
        }
      } else {
        assertSafeJsonOperand(operand, path.source);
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
        child: parseWhereInternal(asObject(op, operand), depth + 1, budget),
      });
    } else {
      throw new KvdbQueryError(`Unknown operator "${op}" at "${path.source}"`);
    }
  }
  return conditions.length === 1 ? conditions[0]! : { kind: "and", children: conditions };
}

/** An object whose keys are all operators ($-prefixed). A plain object value is $eq. */
function isOperatorObject(value: unknown): boolean {
  if (!isPlainObject(value)) return false;
  const keys = Object.keys(value);
  return keys.length > 0 && keys.every((k) => k.startsWith("$"));
}

function parseBranchList(
  op: string,
  value: unknown,
  depth: number,
  budget: ParseBudget,
): QueryNode[] {
  if (!Array.isArray(value)) {
    throw new KvdbQueryError(`${op} expects an array`);
  }
  if (value.length > MAX_QUERY_WIDTH) {
    throw new KvdbQueryError(`${op} exceeds maximum of ${MAX_QUERY_WIDTH} branches`);
  }
  return value.map((branch) => parseWhereInternal(asObject(op, branch), depth, budget));
}

function asObject(op: string, value: unknown): Record<string, unknown> {
  return assertSafePlainObject(op, value);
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
  if (sort.length > MAX_SORT_FIELDS) {
    throw new KvdbQueryError(`sort exceeds maximum of ${MAX_SORT_FIELDS} fields`);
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
      if (spec.path.length > MAX_PATH_LENGTH) {
        throw new KvdbQueryError(
          `Sort path exceeds maximum length of ${MAX_PATH_LENGTH} characters`,
        );
      }
      const parts = spec.path.split(".");
      if (parts.length > MAX_PATH_SEGMENTS) {
        throw new KvdbQueryError(
          `Sort path exceeds maximum of ${MAX_PATH_SEGMENTS} segments`,
        );
      }
      if (DANGEROUS_PATH_SEGMENTS.has(root) || !COLUMN_IDENTIFIER.test(root)) {
        throw new KvdbQueryError(`Invalid column name in sort path "${spec.path}"`);
      }
      path = {
        source: parts[0]!,
        sourceKind: "column",
        segments: parts
          .slice(1)
          .map((part) => validatePathSegment(part, spec.path, "sort path")),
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
    if (query.select.length > MAX_SELECT_PATHS) {
      throw new KvdbQueryError(
        `Too many select paths (${query.select.length}); maximum allowed is ${MAX_SELECT_PATHS}`,
      );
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


