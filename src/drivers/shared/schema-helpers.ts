// Shared driver schema, identifier, and SQL escaping helpers.

import { KvdbConfigError } from "../../core/errors.js";
import { normalizeTableSchema } from "../../core/table-schema.js";
import type { NormalizedSchema, TableSchema } from "../../core/table-schema.js";
import type { QueryNode } from "../../query/ast.js";

export const SQL_IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/;

export function simpleHash(value: string): string {
  let hash = 0;
  for (const char of value) {
    hash = (hash * 31 + char.charCodeAt(0)) >>> 0;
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

/** Escape LIKE wildcards (`\`, `%`, `_`) so prefixes match literally with `ESCAPE '\'`. */
export function escapeSqlLike(prefix: string): string {
  return prefix.replace(/[\\%_]/g, (char) => `\\${char}`);
}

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
}

export function formatSqlDefault(
  value: unknown,
  options: SqlDefaultFormatOptions = {},
): string {
  const escapeStr = (s: string): string => {
    const withSlash = options.escapeBackslash ? s.replace(/\\/g, "\\\\") : s;
    return withSlash.replace(/'/g, "''");
  };
  if (typeof value === "string") return `'${escapeStr(value)}'`;
  if (typeof value === "boolean") {
    return value ? (options.trueLiteral ?? "1") : (options.falseLiteral ?? "0");
  }
  if (value === null) return "NULL";
  if (typeof value === "object") {
    const json = escapeStr(JSON.stringify(value));
    return `'${json}'${options.jsonCast ?? ""}`;
  }
  if (typeof value === "number" && !Number.isFinite(value)) {
    throw new KvdbConfigError(`Non-finite numeric default is not supported: ${String(value)}`);
  }
  return String(value);
}
