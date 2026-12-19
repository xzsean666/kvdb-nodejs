// Table query preparation, soft-delete projection helpers, and explain diagnostics.

import type { Driver } from "../drivers/types.js";
import type { QueryNode, FindOptions, SortValueType } from "../query/ast.js";
import type { TableSchema } from "./table-schema.js";
import { parseWhere, parseSchemaWhere, parseFindOptions } from "../query/parser.js";
import { compileWhere, compileOrderBy } from "../query/compiler.js";
import type { SqlDialect } from "../query/compiler.js";
import { compileMongoFilter } from "../drivers/mongodb/compiler.js";
import { SqliteDialect } from "../drivers/sqlite/dialect.js";
import { PostgresDialect } from "../drivers/postgres/dialect.js";
import { MysqlDialect } from "../drivers/mysql/dialect.js";
import { schemaTableName } from "../drivers/shared/schema-helpers.js";
import { stableStringify } from "./serializer.js";
import type { HookRuntime } from "../plugins/runtime.js";

/** User-facing query document for `find` (parsed into the AST internally). */
export interface FindQuery {
  where?: Record<string, unknown>;
  /** Schema tables may explicitly target indexed secondary keys alongside `value` JSON. */
  keys?: Record<string, unknown>;
  /** Backward-compatible alias for `keys`. */
  columns?: Record<string, unknown>;
  limit?: number;
  offset?: number;
  sort?: { path: string; direction?: "asc" | "desc"; type?: SortValueType }[];
  /** Include logically soft-deleted records. Default: false. */
  includeDeleted?: boolean;
  /** Project only specific dotted fields from returned value objects. */
  select?: string[];
  /** Yield to the Node.js event loop every N streamed rows in synchronous drivers. */
  yieldEvery?: number;
}

export interface QueryExplainResult {
  provider: string;
  namespace: string;
  tableType: "kv" | "schema";
  queryCacheEnabled: boolean;
  queryCacheHitPossible: boolean;
  pendingBatchCount: number;
  willFlushBatch: boolean;
  hasCustomSort: boolean;
  usedPhysicalColumns: string[];
  pushedDownSelect?: string[];
  willUseKeysetCursor: boolean;
  whereAst: QueryNode;
  compiled?: {
    sql?: string;
    paramsCount?: number;
    mongoFilter?: Record<string, unknown>;
  };
  /** Actionable optimization hints derived from backend capabilities and query shape. */
  hints?: string[];
}

export interface QueryCacheOptions {
  enabled?: boolean;
  ttlMs?: number;
}

export function canonicalQueryString(query: FindQuery): string {
  if (query.yieldEvery === undefined) {
    return stableStringify(query);
  }
  const { yieldEvery: _ignored, ...semanticQuery } = query;
  return stableStringify(semanticQuery);
}

export function withSoftDeleteSelect(
  query: FindQuery,
  softDeleteEnabled: boolean,
): FindQuery {
  if (!query.select || query.select.length === 0) return query;
  if (!softDeleteEnabled || query.includeDeleted || query.select.includes("_deletedAt")) {
    return query;
  }
  return { ...query, select: [...query.select, "_deletedAt"] };
}

function mergeSchemaWhere(query: FindQuery): Record<string, unknown> {
  const isPlain = (v: unknown): v is Record<string, unknown> =>
    Boolean(v && typeof v === "object" && !Array.isArray(v));
  const whereCols = isPlain(query.where?.columns) ? query.where!.columns : undefined;
  const whereKeys = isPlain(query.where?.keys) ? query.where!.keys : undefined;
  const explicitKeyFilter =
    query.columns || query.keys || whereCols || whereKeys
      ? {
          ...(whereCols ?? {}),
          ...(whereKeys ?? {}),
          ...(query.columns ?? {}),
          ...(query.keys ?? {}),
        }
      : undefined;
  const { columns: _wc, keys: _wk, ...restWhere } = query.where ?? {};
  return {
    ...restWhere,
    ...(explicitKeyFilter
      ? { keys: explicitKeyFilter }
      : {
          ...(query.where?.columns !== undefined ? { columns: query.where.columns } : {}),
          ...(query.where?.keys !== undefined ? { keys: query.where.keys } : {}),
        }),
  };
}

export async function prepareSchemaQuery(
  query: FindQuery,
  schema: TableSchema,
  softDeleteEnabled: boolean,
  namespace: string,
  hooks: HookRuntime,
): Promise<{ whereNode: QueryNode; findOpts: FindOptions }> {
  const whereParsed = parseSchemaWhere(mergeSchemaWhere(query), schema);
  const baseOpts = parseFindOptions(query, schema);
  const effective = withSoftDeleteSelect(query, softDeleteEnabled);
  const findOpts =
    effective.select && effective.select !== query.select
      ? { ...baseOpts, select: [...effective.select] }
      : baseOpts;
  if (!hooks.has("beforeQuery")) {
    return { whereNode: whereParsed, findOpts };
  }
  const ran = await hooks.run("beforeQuery", {
    namespace,
    where: whereParsed,
    options: findOpts,
  });
  return {
    whereNode: ran.where,
    findOpts: ran.options ?? findOpts,
  };
}

export async function prepareKvQuery(
  query: FindQuery,
  softDeleteEnabled: boolean,
  namespace: string,
  hooks: HookRuntime,
): Promise<{ namespace: string; where: QueryNode; options?: FindOptions }> {
  const whereParsed = parseWhere(query.where);
  const baseOpts = parseFindOptions(query);
  const effective = withSoftDeleteSelect(query, softDeleteEnabled);
  const findOpts =
    effective.select && effective.select !== query.select
      ? { ...baseOpts, select: [...effective.select] }
      : baseOpts;
  if (!hooks.has("beforeQuery")) {
    return {
      namespace,
      where: whereParsed,
      options: findOpts,
    };
  }
  return hooks.run("beforeQuery", {
    namespace,
    where: whereParsed,
    options: findOpts,
  });
}

export function collectColumnNames(node: QueryNode, out: Set<string>): void {
  switch (node.kind) {
    case "cmp":
    case "exists":
      if (node.path.sourceKind === "column") out.add(node.path.source);
      return;
    case "elemMatch":
      if (node.path.sourceKind === "column") out.add(node.path.source);
      collectColumnNames(node.child, out);
      return;
    case "not":
      collectColumnNames(node.child, out);
      return;
    case "and":
    case "or":
    case "nor":
      for (const child of node.children) collectColumnNames(child, out);
      return;
    case "true":
      return;
  }
}

export function buildExplainResult(options: {
  driver: Driver;
  namespace: string;
  schemaName?: string;
  schema?: TableSchema;
  softDeleteEnabled: boolean;
  query: FindQuery;
  queryCacheEnabled: boolean;
  cacheAvailable: boolean;
  inTransaction: boolean;
  pendingBatchCount: number;
  isFlushingNow: boolean;
}): QueryExplainResult {
  const {
    driver,
    namespace,
    schemaName,
    schema,
    softDeleteEnabled,
    query,
    queryCacheEnabled,
    cacheAvailable,
    inTransaction,
    pendingBatchCount,
    isFlushingNow,
  } = options;

  const effective = withSoftDeleteSelect(query, softDeleteEnabled);
  let whereAst: QueryNode;
  let findOpts: FindOptions;
  if (schema) {
    const mergedWhere = mergeSchemaWhere(effective);
    whereAst = parseSchemaWhere(mergedWhere, schema);
    const baseOpts = parseFindOptions(query, schema);
    findOpts =
      effective.select && effective.select !== query.select
        ? { ...baseOpts, select: [...effective.select] }
        : baseOpts;
  } else {
    whereAst = parseWhere(effective.where);
    const baseOpts = parseFindOptions(query);
    findOpts =
      effective.select && effective.select !== query.select
        ? { ...baseOpts, select: [...effective.select] }
        : baseOpts;
  }

  const usedCols = new Set<string>();
  collectColumnNames(whereAst, usedCols);
  if (findOpts.sort) {
    for (const s of findOpts.sort) {
      if (s.path.sourceKind === "column") usedCols.add(s.path.source);
    }
  }

  const sortLen = findOpts.sort?.length ?? 0;
  const hasCustomSort = sortLen > 0;
  const isPgOrMysql = driver.provider === "postgres" || driver.provider === "mysql";
  const willUseKeysetCursor =
    isPgOrMysql && (sortLen === 0 || (sortLen === 1 && (findOpts.offset ?? 0) === 0));

  let compiled: QueryExplainResult["compiled"];
  if (driver.provider === "sqlite" || driver.provider === "postgres" || driver.provider === "mysql") {
    const isMysql = driver.provider === "mysql";
    const q = (ident: string) => (isMysql ? `\`${ident}\`` : `"${ident}"`);
    const dialect: SqlDialect =
      driver.provider === "sqlite"
        ? new SqliteDialect("value", schema ? schemaTableName(schemaName ?? namespace) : undefined)
        : driver.provider === "postgres"
          ? new PostgresDialect("value")
          : new MysqlDialect("value");
    const frag = compileWhere(whereAst, dialect);
    const clauses = [
      `(${q("expires_at")} IS NULL OR ${q("expires_at")} > ${dialect.placeholder(frag.params.length)})`,
      `(${frag.sql})`,
    ];
    let paramsCount = frag.params.length + 1;
    if (!schema) {
      clauses.push(`${q("key")} LIKE ${dialect.placeholder(paramsCount)} ESCAPE '|'`);
      paramsCount++;
    }
    let sql = `WHERE ${clauses.join(" AND ")}`;
    if (findOpts.sort && findOpts.sort.length > 0) {
      sql += ` ORDER BY ${compileOrderBy(findOpts.sort, dialect)}`;
    }
    if (findOpts.limit !== undefined) {
      sql += ` LIMIT ${dialect.placeholder(paramsCount++)}`;
    }
    if (findOpts.offset !== undefined) {
      sql += ` OFFSET ${dialect.placeholder(paramsCount++)}`;
    }
    compiled = { sql, paramsCount };
  } else if (driver.provider === "mongodb") {
    compiled = { mongoFilter: compileMongoFilter(whereAst) };
  }

  const queryCacheHitPossible = Boolean(
    queryCacheEnabled &&
      cacheAvailable &&
      !inTransaction &&
      pendingBatchCount === 0 &&
      !isFlushingNow,
  );

  const hints: string[] = [];
  if (schema && usedCols.size === 0 && whereAst.kind !== "true") {
    hints.push(
      "Query filters JSON payload instead of physical schema keys; consider adding a secondary key for frequent filters.",
    );
  }
  if (!schema && driver.capabilities.jsonQuery === "none" && whereAst.kind !== "true") {
    hints.push(
      `Provider "${driver.provider}" evaluates JSON filters in-memory over scanned keys; consider SchemaTable or prefix lookups for large datasets.`,
    );
  }
  if (isPgOrMysql && hasCustomSort && !willUseKeysetCursor) {
    hints.push(
      "Multi-column sort or non-zero offset disables keyset cursor optimization and falls back to OFFSET pagination.",
    );
  }
  if (pendingBatchCount > 0 || isFlushingNow) {
    hints.push("Pending micro-batch writes exist and will be flushed automatically before running this query.");
  }

  return {
    provider: driver.provider,
    namespace,
    tableType: schema ? "schema" : "kv",
    queryCacheEnabled,
    queryCacheHitPossible,
    pendingBatchCount,
    willFlushBatch: pendingBatchCount > 0 || isFlushingNow,
    hasCustomSort,
    usedPhysicalColumns: Array.from(usedCols),
    pushedDownSelect: findOpts.select,
    willUseKeysetCursor,
    whereAst,
    compiled,
    hints,
  };
}
