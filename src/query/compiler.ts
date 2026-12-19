// Query compiler — lowers a QueryNode AST into SQL (docs/ARCHITECTURE.md KD-2).
//
// The logical structure (and/or/nor/not) is backend-agnostic and handled here.
// Only the parts that genuinely differ between SQL engines — how to extract a
// scalar at a JSON path, how to test presence, and the placeholder style — are
// delegated to a `SqlDialect`. SQLite and Postgres each provide one; the walker
// is shared. This is the "per-backend visitor" from the architecture.

import type { CompareOp, FieldPath, QueryNode, SortSpec, SortValueType } from "./ast.js";
import type { JsonValue } from "../types/json.js";
import { KvdbQueryError } from "../core/errors.js";

export const MAX_LIKE_PATTERN_LENGTH = 1024;
export const MAX_LIKE_WILDCARD_SEGMENTS = 12;

/**
 * Validate `$like` pattern bounds identically across parser, SQL compilers, and MongoDB compiler:
 * - maximum raw length: 1024 characters
 * - maximum collapsed `%` wildcard count: 12
 * Returns the pattern with consecutive `%` collapsed.
 */
export function assertValidLikePattern(pattern: string, pathSource?: string): string {
  const location = pathSource ? ` at "${pathSource}"` : "";
  if (pattern.length > MAX_LIKE_PATTERN_LENGTH) {
    throw new KvdbQueryError(
      `$like pattern exceeds maximum length of ${MAX_LIKE_PATTERN_LENGTH} characters${location}`,
    );
  }
  const collapsed = pattern.replace(/%+/g, "%");
  const wildcardCount = (collapsed.match(/%/g) ?? []).length;
  if (wildcardCount > MAX_LIKE_WILDCARD_SEGMENTS) {
    throw new KvdbQueryError(
      `$like pattern exceeds maximum of ${MAX_LIKE_WILDCARD_SEGMENTS} wildcard segments${location}`,
    );
  }
  return collapsed;
}

/** Escape LIKE wildcards (`escapeChar`, `%`, `_`) so text matches literally with `ESCAPE '<escapeChar>'`. */
export function escapeSqlLike(prefix: string, escapeChar = "\\"): string {
  const escapedChar = escapeChar.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const pattern = new RegExp(`[${escapedChar}%_]`, "g");
  return prefix.replace(pattern, (char) => `${escapeChar}${char}`);
}

export interface SqlFragment {
  sql: string;
  params: unknown[];
}

export interface SortTargetExpr {
  expr: string;
  wrapParam?: (placeholder: string) => string;
  formatParam?: (value: unknown) => unknown;
}

/**
 * The engine-specific knobs. A dialect renders JSON access and placeholders;
 * everything else (boolean structure, IN lists, presence) is composed here.
 */
export interface SqlDialect {
  /**
   * SQL expression returning the scalar stored at `path`. `valueHint` is the
   * value this scalar will be compared against (when known): engines that
   * return JSON text (Postgres) use it to pick a numeric/boolean/text cast.
   * Engines that already return typed scalars (SQLite) ignore it.
   */
  scalarAt(path: FieldPath, valueHint?: JsonValue): string;
  /** SQL boolean expression that is true when `path` exists in the document. */
  pathExists(path: FieldPath): string;
  /** Render the placeholder for the param at zero-based `position`. */
  placeholder(position: number): string;
  /** Coerce a JS value into the engine's bound-parameter form. */
  coerceParam(value: JsonValue): unknown;
  /** Optional SQL boolean guard asserting that `path` evaluates to a JSON/column string. */
  isString?(path: FieldPath): string;
  /** Optional SQL boolean guard asserting that `path` evaluates to a JSON/column number. */
  isNumber?(path: FieldPath): string;
  /** Optional SQL boolean guard asserting that `path` evaluates to a JSON boolean. */
  isBoolean?(path: FieldPath): string;
  /** Optional SQL predicate for `$size` on JSON array at `path`. */
  arraySize?(path: FieldPath, sizeParamSql: string): string;
  /** Optional SQL predicate for `$all` array containment on `path`. */
  arrayAll?(path: FieldPath, values: JsonValue[], params: unknown[]): string;
  /** Optional SQL expression returning projected JSON array `[isObj, rawIfNotObj, exists0, val0, ...]`. */
  selectValueExpr?(paths: FieldPath[], valueCol?: string): string;
  /** Optional type-aware sort expression & parameter wrapper for ORDER BY / Keyset cursors. */
  sortTarget?(path: FieldPath, sortType?: SortValueType): SortTargetExpr;
}

/** Compile a WHERE AST into an SQL fragment with positional params. */
export function compileWhere(node: QueryNode, dialect: SqlDialect): SqlFragment {
  const params: unknown[] = [];
  const sql = walk(node, dialect, params);
  return { sql, params };
}

/** Compile sort specs into an ORDER BY clause (without the keyword). */
export function compileOrderBy(sort: SortSpec[], dialect: SqlDialect): string {
  return sort
    .map((spec) => {
      const expr = dialect.sortTarget
        ? dialect.sortTarget(spec.path, spec.type).expr
        : dialect.scalarAt(spec.path);
      return `${expr} ${spec.direction === "desc" ? "DESC" : "ASC"}`;
    })
    .join(", ");
}

function walk(node: QueryNode, dialect: SqlDialect, params: unknown[]): string {
  switch (node.kind) {
    case "true":
      return "1=1";
    case "and":
      return combine(node.children, "AND", dialect, params);
    case "or":
      return combine(node.children, "OR", dialect, params);
    case "nor":
      return `NOT (${combine(node.children, "OR", dialect, params)})`;
    case "not":
      return `NOT (${walk(node.child, dialect, params)})`;
    case "exists":
      return node.value ? dialect.pathExists(node.path) : `NOT (${dialect.pathExists(node.path)})`;
    case "cmp":
      return compileCompare(node.op, node.path, node.value, dialect, params);
    case "elemMatch":
      // v1: not yet supported by the SQL dialects; surfaced explicitly.
      throw new KvdbQueryError("$elemMatch is not supported by the SQL backends in v1");
    default: {
      const exhaustive: never = node;
      throw new KvdbQueryError(`Unhandled query node: ${JSON.stringify(exhaustive)}`);
    }
  }
}

function combine(
  children: QueryNode[],
  operator: "AND" | "OR",
  dialect: SqlDialect,
  params: unknown[],
): string {
  if (children.length === 0) return operator === "AND" ? "1=1" : "1=0";
  return children.map((child) => `(${walk(child, dialect, params)})`).join(` ${operator} `);
}

function typeGuardFor(dialect: SqlDialect, path: FieldPath, valueType: string): string | undefined {
  if (valueType === "string" && dialect.isString) return dialect.isString(path);
  if (valueType === "number" && dialect.isNumber) return dialect.isNumber(path);
  if (valueType === "boolean" && dialect.isBoolean) return dialect.isBoolean(path);
  return undefined;
}

function compileCompare(
  op: CompareOp,
  path: FieldPath,
  value: JsonValue,
  dialect: SqlDialect,
  params: unknown[],
): string {
  if (op === "$in" || op === "$nin") {
    if (!Array.isArray(value)) {
      throw new KvdbQueryError(`${op} expects an array at "${path.source}"`);
    }
    if (value.length === 0) {
      // $in [] matches nothing; $nin [] matches everything.
      return op === "$in" ? "1=0" : "1=1";
    }
    const hasNull = value.some((item) => item === null || item === undefined);
    const nonNull = value.filter((item) => item !== null && item !== undefined);
    if (nonNull.length === 0) {
      // Only null/undefined in list
      const left = dialect.scalarAt(path);
      return op === "$in" ? `${left} IS NULL` : `${left} IS NOT NULL`;
    }
    const groups = new Map<string, JsonValue[]>();
    for (const item of nonNull) {
      const t = typeof item;
      if (t !== "string" && t !== "number" && t !== "boolean") {
        throw new KvdbQueryError(
          `${op} does not support object or array operands on SQL backends at "${path.source}"`,
        );
      }
      const list = groups.get(t);
      if (list) list.push(item);
      else groups.set(t, [item]);
    }
    if (op === "$in") {
      const parts: string[] = [];
      if (hasNull) {
        parts.push(`${dialect.scalarAt(path)} IS NULL`);
      }
      for (const [groupType, group] of groups.entries()) {
        const left = dialect.scalarAt(path, group[0]);
        const placeholders = group.map((item) => bind(dialect, params, item)).join(", ");
        const guard = typeGuardFor(dialect, path, groupType);
        const expr = guard ? `(${guard} AND ${left} IN (${placeholders}))` : `${left} IN (${placeholders})`;
        parts.push(expr);
      }
      return parts.length === 1 ? parts[0]! : `(${parts.join(" OR ")})`;
    }
    // Mongo $nin matches absent/null fields unless null itself is in the excluded list.
    // Within each typed branch, a NULL typed-cast means the value is a different non-null
    // JSON type (not excluded by this branch); top-level IS NOT NULL already excludes null/missing.
    const parts: string[] = [];
    if (hasNull) {
      parts.push(`${dialect.scalarAt(path)} IS NOT NULL`);
    }
    for (const [groupType, group] of groups.entries()) {
      const left = dialect.scalarAt(path, group[0]);
      const placeholders = group.map((item) => bind(dialect, params, item)).join(", ");
      const guard = typeGuardFor(dialect, path, groupType);
      const notTypeGuard = guard ? `NOT (${guard}) OR ` : "";
      parts.push(`(${left} IS NULL OR ${notTypeGuard}${left} NOT IN (${placeholders}))`);
    }
    return parts.length === 1 ? parts[0]! : `(${parts.join(" AND ")})`;
  }

  const left = dialect.scalarAt(path, value);

  if (op === "$ne") {
    if (value === null || value === undefined) {
      return `${left} IS NOT NULL`;
    }
    if (typeof value === "object") {
      throw new KvdbQueryError(
        `$ne does not support object or array operands on SQL backends at "${path.source}"`,
      );
    }
    // Mongo $ne also matches when the field is absent/null or a different type.
    const guard = typeGuardFor(dialect, path, typeof value);
    const notTypeGuard = guard ? `NOT (${guard}) OR ` : "";
    return `(${left} IS NULL OR ${notTypeGuard}${left} <> ${bind(dialect, params, value)})`;
  }

  if (op === "$startsWith" || op === "$contains" || op === "$like") {
    if (typeof value !== "string") {
      throw new KvdbQueryError(`${op} expects a string at "${path.source}"`);
    }
    const textLeft = dialect.scalarAt(path, "");
    const strGuard = dialect.isString ? `${dialect.isString(path)} AND ` : "";
    if (op === "$like") {
      const collapsed = assertValidLikePattern(value, path.source);
      // Use '|' as explicit ESCAPE char so literal backslashes behave identically
      // across SQLite, PostgreSQL, MySQL, MongoDB, and the JS evaluator.
      const sqlPattern = collapsed.replace(/\|/g, "||");
      return `(${strGuard}${textLeft} LIKE ${bind(dialect, params, sqlPattern)} ESCAPE '|')`;
    }
    const pattern =
      op === "$startsWith"
        ? `${escapeSqlLike(value, "|")}%`
        : `%${escapeSqlLike(value, "|")}%`;
    return `(${strGuard}${textLeft} LIKE ${bind(dialect, params, pattern)} ESCAPE '|')`;
  }

  if (op === "$size") {
    if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
      throw new KvdbQueryError(`$size expects a non-negative safe integer at "${path.source}"`);
    }
    if (!dialect.arraySize) {
      throw new KvdbQueryError(`$size is not supported by this SQL dialect`);
    }
    return dialect.arraySize(path, bind(dialect, params, value));
  }

  if (op === "$all") {
    if (!Array.isArray(value)) {
      throw new KvdbQueryError(`$all expects an array at "${path.source}"`);
    }
    if (value.length === 0) return "1=0";
    if (!dialect.arrayAll) {
      throw new KvdbQueryError(`$all is not supported by this SQL dialect`);
    }
    return dialect.arrayAll(path, value, params);
  }

  const sqlOperator = { $eq: "=", $gt: ">", $gte: ">=", $lt: "<", $lte: "<=" }[op as string];
  if (!sqlOperator) {
    throw new KvdbQueryError(`Unsupported comparison operator "${String(op)}"`);
  }
  if ((value === null || value === undefined) && op === "$eq") {
    return `${left} IS NULL`;
  }
  if (value === null || value === undefined) {
    return "1=0";
  }
  if (typeof value === "object") {
    throw new KvdbQueryError(
      `${String(op)} does not support object or array operands on SQL backends at "${path.source}"`,
    );
  }
  const expr = `${left} ${sqlOperator} ${bind(dialect, params, value)}`;
  const guard = typeGuardFor(dialect, path, typeof value);
  if (guard) {
    return `(${guard} AND ${expr})`;
  }
  return expr;
}

function bind(dialect: SqlDialect, params: unknown[], value: JsonValue): string {
  const placeholder = dialect.placeholder(params.length);
  params.push(dialect.coerceParam(value));
  return placeholder;
}
