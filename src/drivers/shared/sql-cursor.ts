// Shared SQL keyset & offset streaming pagination generator for PostgreSQL and MySQL
// (reused by both KV drivers and physical SchemaTable drivers to avoid 4× duplication).

import type { FindOptions } from "../../query/ast.js";
import type { SqlDialect } from "../../query/compiler.js";
import { compileOrderBy, compileWhere } from "../../query/compiler.js";
import type { QueryNode } from "../../query/ast.js";
import { buildSingleSortKeysetClause } from "./schema-helpers.js";

export interface SqlCursorBatchOptions<Row> {
  dialectName: "postgres" | "mysql";
  dialect: SqlDialect;
  selectCols: string;
  tableRef: string;
  pkExpr: string;
  where: QueryNode;
  options?: FindOptions;
  /** Optional prefix LIKE filter (KV tables only). */
  prefixFilter?: {
    columnExpr: string;
    likePattern: string;
  };
  /** SQL escaping helper for LIKE (e.g. `ESCAPE '|'` or `ESCAPE '\\'`). */
  likeEscapeClause?: string;
  /** Quote an identifier (e.g. `"expires_at"` vs `` `expires_at` ``). */
  quoteIdent: (ident: string) => string;
  /** Batch size per query (default 500). */
  batchSize?: number;
  /** Execute a single SQL batch and return rows. */
  queryRows: (sql: string, params: unknown[]) => Promise<Row[]>;
  /** Extract primary key value (raw DB value) for cursor tie-breaking. */
  extractPk: (row: Row) => string | number;
  /** Map a row into its yielded value (receives `sortAlias` value if single-sort keyset active). */
  mapRow: (row: Row) => unknown;
}

const DEFAULT_BATCH_SIZE = 500;
const SORT_ALIAS = "_sort_val";

/**
 * Stream rows from PostgreSQL or MySQL using:
 * 1. PK keyset pagination (`pk > lastPk`) when unsorted (with `offset === 0`)
 * 2. NULL-safe single-column sort + PK tiebreaker keyset pagination when `sort.length === 1` and `offset === 0`
 * 3. Fallback `OFFSET` pagination for multi-column sort or non-zero initial offset
 */
export async function* streamSqlCursor<Row extends Record<string, unknown>, Out>(
  cfg: SqlCursorBatchOptions<Row>,
): AsyncGenerator<Out, void, unknown> {
  const {
    dialectName,
    dialect,
    selectCols,
    tableRef,
    pkExpr,
    where,
    options,
    prefixFilter,
    quoteIdent,
    queryRows,
    extractPk,
  } = cfg;

  const limit = options?.limit;
  if (limit !== undefined && limit <= 0) return;

  const batchSize = cfg.batchSize ?? DEFAULT_BATCH_SIZE;
  const initialOffset = options?.offset ?? 0;
  const sortLen = options?.sort?.length ?? 0;
  const singleSort = sortLen === 1 && initialOffset === 0 ? options!.sort![0]! : undefined;
  const useDefaultKeyset = sortLen === 0 && initialOffset === 0;
  const expiresCol = quoteIdent("expires_at");
  const placeholder = (index: number) => (dialectName === "postgres" ? `$${index}` : "?");

  let yielded = 0;
  let lastPk: string | number | undefined;
  let lastSortVal: unknown;
  let currentOffset = initialOffset;
  const now = Date.now();

  while (true) {
    const remaining = limit !== undefined ? limit - yielded : batchSize;
    if (remaining <= 0) break;
    const take = Math.min(batchSize, remaining);

    const frag = compileWhere(where, dialect);
    const params: unknown[] = [...frag.params];
    const clauses: string[] = [];

    params.push(now);
    clauses.push(`(${expiresCol} IS NULL OR ${expiresCol} > ${placeholder(params.length)})`);

    if (prefixFilter) {
      params.push(prefixFilter.likePattern);
      const escapeClause = cfg.likeEscapeClause ? ` ${cfg.likeEscapeClause}` : "";
      clauses.push(`${prefixFilter.columnExpr} LIKE ${placeholder(params.length)}${escapeClause}`);
    }

    if (frag.sql && frag.sql !== "1=1" && frag.sql !== "TRUE") {
      clauses.push(`(${frag.sql})`);
    }

    let extraSelect = "";
    let orderBySql = "";

    if (singleSort) {
      const target = dialect.sortTarget
        ? dialect.sortTarget(singleSort.path, singleSort.type)
        : { expr: dialect.scalarAt(singleSort.path) };
      extraSelect = `, (${target.expr}) AS ${quoteIdent(SORT_ALIAS)}`;
      const dir = singleSort.direction === "desc" ? "DESC" : "ASC";
      orderBySql = `ORDER BY (${target.expr}) ${dir}, ${pkExpr} ASC`;

      if (lastPk !== undefined) {
        const keysetClause = buildSingleSortKeysetClause({
          dialect: dialectName,
          sortExpr: target.expr,
          pkExpr,
          direction: singleSort.direction === "desc" ? "desc" : "asc",
          lastSortVal,
          lastPk,
          params,
          wrapSortParam: target.wrapParam,
          formatSortParam: target.formatParam,
        });
        clauses.push(keysetClause);
      }
    } else if (useDefaultKeyset) {
      orderBySql = `ORDER BY ${pkExpr} ASC`;
      if (lastPk !== undefined) {
        params.push(lastPk);
        clauses.push(`${pkExpr} > ${placeholder(params.length)}`);
      }
    } else {
      orderBySql = options?.sort?.length
        ? `ORDER BY ${compileOrderBy(options.sort, dialect)}, ${pkExpr} ASC`
        : `ORDER BY ${pkExpr} ASC`;
    }

    params.push(take);
    const limitSql = `LIMIT ${placeholder(params.length)}`;

    let offsetSql = "";
    if (!singleSort && !useDefaultKeyset) {
      params.push(currentOffset);
      offsetSql = `OFFSET ${placeholder(params.length)}`;
    }

    const sql = `SELECT ${selectCols}${extraSelect} FROM ${tableRef} WHERE ${clauses.join(" AND ")} ${orderBySql} ${limitSql} ${offsetSql}`;
    const rows = await queryRows(sql, params);
    if (rows.length === 0) break;

    for (const row of rows) {
      yield cfg.mapRow(row) as Out;
      yielded++;
      if (limit !== undefined && yielded >= limit) return;
    }

    const lastRow = rows[rows.length - 1]!;
    if (singleSort) {
      lastSortVal = lastRow[SORT_ALIAS];
      lastPk = extractPk(lastRow);
    } else if (useDefaultKeyset) {
      lastPk = extractPk(lastRow);
    } else {
      currentOffset += rows.length;
    }

    if (rows.length < take) break;
  }
}
