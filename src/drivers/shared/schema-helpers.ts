// Shared driver schema, identifier, and SQL escaping helpers.

import { KvdbConfigError } from "../../core/errors.js";
import { stableStringify } from "../../core/serializer.js";
import { normalizeTableSchema } from "../../core/table-schema.js";
import type { KeyDefinition, KeyType, NormalizedSchema, TableSchema } from "../../core/table-schema.js";
import type { QueryNode } from "../../query/ast.js";

export const SQL_IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/;

export function simpleHash(value: string): string {
  let hash = 0;
  for (const char of value) {
    hash = (hash * 31 + (char.codePointAt(0) ?? 0)) >>> 0;
  }
  return hash.toString(36);
}

export function schemaTableName(name: string, maxSafeLen = 40): string {
  const hash = simpleHash(name);
  const safe = name.replace(/[^A-Za-z0-9_]/g, "_").slice(0, maxSafeLen);
  return `kvdb_schema_${safe}_${hash}`;
}

export function safeIndexName(raw: string, maxLen = 63): string {
  if (raw.length <= maxLen) return raw;
  const hash = simpleHash(raw);
  return `idx_${hash}_${raw.slice(0, Math.max(16, maxLen - hash.length - 5))}`;
}

export { escapeSqlLike } from "../../query/compiler.js";

export function validateQueryColumns(node: QueryNode, schema: TableSchema): void {
  const norm = normalizeTableSchema(schema);
  validateQueryColumnsInner(node, norm);
}

function validateQueryColumnsInner(node: QueryNode, schema: NormalizedSchema): void {
  if (node.kind === "cmp" || node.kind === "exists" || node.kind === "elemMatch") {
    if (node.path.sourceKind === "column") {
      const col = node.path.source;
      if (col !== schema.primaryKey.name && !Object.hasOwn(schema.keys, col)) {
        throw new KvdbConfigError(`Unknown schema column: ${col}`);
      }
    }
    if (node.kind === "elemMatch") validateQueryColumnsInner(node.child, schema);
    return;
  }
  if (node.kind === "and" || node.kind === "or" || node.kind === "nor") {
    for (const child of node.children) validateQueryColumnsInner(child, schema);
  }
  if (node.kind === "not") validateQueryColumnsInner(node.child, schema);
}

export interface SqlDefaultFormatOptions {
  escapeBackslash?: boolean;
  trueLiteral?: string;
  falseLiteral?: string;
  jsonCast?: string;
  isJsonColumn?: boolean;
}

export function formatSqlDefault(
  value: unknown,
  options: SqlDefaultFormatOptions = {},
): string {
  const escapeStr = (s: string): string => {
    const withSlash = options.escapeBackslash ? s.replace(/\\/g, "\\\\") : s;
    return withSlash.replace(/'/g, "''");
  };
  if (value === null) return "NULL";
  if (typeof value === "number" && !Number.isFinite(value)) {
    throw new KvdbConfigError(`Non-finite numeric default is not supported: ${String(value)}`);
  }
  if (options.isJsonColumn) {
    const json = JSON.stringify(value);
    if (json === undefined) {
      throw new KvdbConfigError("JSON default value serialized to undefined");
    }
    return `'${escapeStr(json)}'${options.jsonCast ?? ""}`;
  }
  if (typeof value === "string") return `'${escapeStr(value)}'`;
  if (typeof value === "boolean") {
    return value ? (options.trueLiteral ?? "1") : (options.falseLiteral ?? "0");
  }
  if (typeof value === "object") {
    const json = JSON.stringify(value);
    if (json === undefined) {
      throw new KvdbConfigError("Object default value serialized to undefined");
    }
    return `'${escapeStr(json)}'${options.jsonCast ?? ""}`;
  }
  return String(value);
}

/**
 * Build a NULL-safe keyset cursor filter predicate for single-column sorts with a
 * deterministic ascending primary key tiebreaker.
 * Accounts for PostgreSQL (ASC = NULLS LAST, DESC = NULLS FIRST) and MySQL
 * (ASC = NULLS FIRST, DESC = NULLS LAST).
 */
export function buildSingleSortKeysetClause(options: {
  dialect: "postgres" | "mysql";
  sortExpr: string;
  pkExpr: string;
  direction: "asc" | "desc";
  lastSortVal: unknown;
  lastPk: string | number;
  params: unknown[];
  wrapSortParam?: (placeholder: string) => string;
  formatSortParam?: (value: unknown) => unknown;
}): string {
  const {
    dialect,
    sortExpr,
    pkExpr,
    direction,
    lastSortVal,
    lastPk,
    params,
    wrapSortParam,
    formatSortParam,
  } = options;
  const bind = (val: unknown): string => {
    const idx = params.push(val);
    return dialect === "postgres" ? `$${idx}` : "?";
  };
  const bindSort = (val: unknown): string => {
    const formatted = formatSortParam ? formatSortParam(val) : val;
    const p = bind(formatted);
    return wrapSortParam ? wrapSortParam(p) : p;
  };
  const isNull = lastSortVal === null || lastSortVal === undefined;
  const isAsc = direction === "asc";

  if (dialect === "postgres") {
    // Postgres ASC puts NULLS LAST; DESC puts NULLS FIRST
    if (isAsc) {
      if (isNull) {
        return `((${sortExpr}) IS NULL AND ${pkExpr} > ${bind(lastPk)})`;
      }
      const pSort = bindSort(lastSortVal);
      const pPk = bind(lastPk);
      return `((${sortExpr}) > ${pSort} OR (${sortExpr}) IS NULL OR ((${sortExpr}) = ${pSort} AND ${pkExpr} > ${pPk}))`;
    }
    if (isNull) {
      return `(((${sortExpr}) IS NULL AND ${pkExpr} > ${bind(lastPk)}) OR (${sortExpr}) IS NOT NULL)`;
    }
    const pSort = bindSort(lastSortVal);
    const pPk = bind(lastPk);
    return `((${sortExpr}) < ${pSort} OR ((${sortExpr}) = ${pSort} AND ${pkExpr} > ${pPk}))`;
  }

  // MySQL: ASC puts NULLS FIRST; DESC puts NULLS LAST
  if (isAsc) {
    if (isNull) {
      return `(((${sortExpr}) IS NULL AND ${pkExpr} > ${bind(lastPk)}) OR (${sortExpr}) IS NOT NULL)`;
    }
    const pGt = bindSort(lastSortVal);
    const pEq = bindSort(lastSortVal);
    const pPk = bind(lastPk);
    return `((${sortExpr}) > ${pGt} OR ((${sortExpr}) = ${pEq} AND ${pkExpr} > ${pPk}))`;
  }
  if (isNull) {
    return `((${sortExpr}) IS NULL AND ${pkExpr} > ${bind(lastPk)})`;
  }
  const pLt = bindSort(lastSortVal);
  const pEq = bindSort(lastSortVal);
  const pPk = bind(lastPk);
  return `((${sortExpr}) < ${pLt} OR (${sortExpr}) IS NULL OR ((${sortExpr}) = ${pEq} AND ${pkExpr} > ${pPk}))`;
}

/**
 * Normalize a GROUP BY bucket key from any driver (`sqlite`, `postgres`, `mysql`, `mongodb`)
 * into a canonical string key (boolean -> `"true"`/`"false"`, JSON object/array -> `stableStringify`).
 */
export function normalizeGroupCountKey(rawKey: unknown, colType: KeyType | undefined): string {
  if (colType === "boolean") {
    if (rawKey === false || rawKey === 0 || rawKey === "0" || rawKey === "false") {
      return "false";
    }
    return Boolean(rawKey) ? "true" : "false";
  }
  if (colType === "json" && typeof rawKey === "object" && rawKey !== null) {
    return stableStringify(rawKey);
  }
  return String(rawKey);
}

/**
 * Return the configured column default when present, otherwise SQL/Mongo `null`.
 */
export function applyMissingColumnDefault(def: KeyDefinition): unknown {
  return def.default !== undefined ? def.default : null;
}
