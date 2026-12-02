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
  /** Schema tables may explicitly target physical columns or value JSON. */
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

export async function prepareSchemaQuery(
  query: FindQuery,
  schema: TableSchema,
  softDeleteEnabled: boolean,
  namespace: string,
  hooks: HookRuntime,
): Promise<{ whereNode: QueryNode; findOpts: FindOptions }> {
  const effective = withSoftDeleteSelect(query, softDeleteEnabled);
  const mergedWhere = {
    ...(effective.where ?? {}),
    ...(effective.columns ? { columns: effective.columns } : {}),
  };
  const whereParsed = parseSchemaWhere(mergedWhere, schema);
  const findOpts = parseFindOptions(effective, schema);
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
  const effective = withSoftDeleteSelect(query, softDeleteEnabled);
  const whereParsed = parseWhere(effective.where);
  const findOpts = parseFindOptions(effective);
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
    const mergedWhere = {
      ...(effective.where ?? {}),
      ...(effective.columns ? { columns: effective.columns } : {}),
    };
    whereAst = parseSchemaWhere(mergedWhere, schema);
    findOpts = parseFindOptions(effective, schema);
  } else {
    whereAst = parseWhere(effective.where);
    findOpts = parseFindOptions(effective);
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
    const dialect: SqlDialect =
      driver.provider === "sqlite"
        ? new SqliteDialect("value", schema ? schemaTableName(schemaName ?? namespace) : undefined)
        : driver.provider === "postgres"
          ? new PostgresDialect("value")
          : new MysqlDialect("value");
    const frag = compileWhere(whereAst, dialect);
    const clauses = [
      `("expires_at" IS NULL OR "expires_at" > ${dialect.placeholder(frag.params.length)})`,
      `(${frag.sql})`,
    ];
    let paramsCount = frag.params.length + 1;
    if (!schema) {
      clauses.push(`"key" LIKE ${dialect.placeholder(paramsCount)} ESCAPE '|'`);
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
  };
}
