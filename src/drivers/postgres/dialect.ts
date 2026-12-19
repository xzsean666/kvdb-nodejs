// PostgreSQL (jsonb) SQL dialect for the query compiler (docs/ARCHITECTURE.md §4.2).
//
// The value is stored as TEXT (canonical JSON, for exact round-trips) and cast
// to jsonb for querying. jsonb's `#>>` path operator always returns TEXT, so —
// unlike SQLite — we must cast the extracted scalar to match the comparison
// value's type (numeric/boolean), or numeric comparisons would sort lexically.
// `#>>` over a *missing* path yields SQL NULL, giving a clean presence test via
// jsonb_extract_path (NULL = absent), aligned with Mongo $exists semantics.
//
// The numeric/boolean cast is guarded by `jsonb_typeof(...) = '<type>'` inside a
// CASE: a plain `(text)::numeric` THROWS on a row whose value at the path is a
// string (e.g. one document storing `{age:"old"}`), which would crash an entire
// query. The CASE yields NULL for the wrong type instead — Mongo-style type
// bracketing — and never raises. ensureIndex builds an index on this exact
// expression, so range/eq queries stay index-backed.

import type { SqlDialect, SortTargetExpr } from "../../query/compiler.js";
import type { FieldPath, SortValueType } from "../../query/ast.js";
import type { JsonValue } from "../../types/json.js";

export class PostgresDialect implements SqlDialect {
  private readonly column: string;
  private readonly jsonColumns?: ReadonlySet<string>;
  private readonly nonStringColumns?: ReadonlySet<string>;
  constructor(
    column: string = "value",
    jsonColumns?: ReadonlySet<string>,
    nonStringColumns?: ReadonlySet<string>,
  ) {
    this.column = column === "value" ? "value" : quoteIdentifier(column);
    this.jsonColumns = jsonColumns;
    this.nonStringColumns = nonStringColumns;
  }

  scalarAt(path: FieldPath, valueHint?: JsonValue): string {
    const sourceCol =
      path.sourceKind === "column" ? quoteIdentifier(path.source) : this.column;
    if (path.sourceKind === "column" && path.segments.length === 0) {
      // Cast known non-string physical columns (e.g. BIGINT) to text when compared against
      // a string parameter so PostgreSQL returns no match instead of raising 22P02.
      if (typeof valueHint === "string" && this.nonStringColumns?.has(path.source)) {
        return `(${sourceCol})::text`;
      }
      return sourceCol;
    }
    const json = `'{${pathArray(path)}}'`;
    const text = `((${sourceCol})::jsonb #>> ${json})`;
    switch (typeof valueHint) {
      case "number":
        return this.typedCast(sourceCol, json, text, "number", "numeric");
      case "boolean":
        return this.typedCast(sourceCol, json, text, "boolean", "boolean");
      case "string":
        return `(CASE WHEN jsonb_typeof((${sourceCol})::jsonb #> ${json}) = 'string' THEN ${text} END)`;
      default:
        return text;
    }
  }

  /**
   * `CASE WHEN jsonb_typeof(path) = '<jsonType>' THEN (text)::<sqlType> END` —
   * a NULL-on-mismatch cast that never throws on heterogeneous JSON.
   */
  private typedCast(
    sourceCol: string,
    json: string,
    text: string,
    jsonType: string,
    sqlType: string,
  ): string {
    const typeof_ = `jsonb_typeof((${sourceCol})::jsonb #> ${json})`;
    return `(CASE WHEN ${typeof_} = '${jsonType}' THEN (${text})::${sqlType} END)`;
  }

  pathExists(path: FieldPath): string {
    if (path.sourceKind === "column") {
      const col = quoteIdentifier(path.source);
      if (path.segments.length === 0) return `${col} IS NOT NULL`;
      return `jsonb_extract_path((${col})::jsonb, ${pathLiterals(path)}) IS NOT NULL`;
    }
    return `jsonb_extract_path((${this.column})::jsonb, ${pathLiterals(path)}) IS NOT NULL`;
  }


  placeholder(position: number): string {
    return `$${position + 1}`;
  }

  coerceParam(value: JsonValue): unknown {
    // node-postgres maps JS numbers/booleans/strings to the right types.
    return value;
  }

  isString(path: FieldPath): string {
    if (path.sourceKind === "column" && path.segments.length === 0) {
      if (this.nonStringColumns?.has(path.source)) {
        return "FALSE";
      }
      return `pg_typeof(${quoteIdentifier(path.source)})::text IN ('text', 'character varying')`;
    }
    const sourceCol = path.sourceKind === "column" ? quoteIdentifier(path.source) : this.column;
    const json = `'{${pathArray(path)}}'`;
    return `jsonb_typeof((${sourceCol})::jsonb #> ${json}) = 'string'`;
  }

  private jsonbTarget(path: FieldPath): string {
    if (path.sourceKind === "column" && path.segments.length === 0) {
      return `(${quoteIdentifier(path.source)})::jsonb`;
    }
    const sourceCol = path.sourceKind === "column" ? quoteIdentifier(path.source) : this.column;
    return `((${sourceCol})::jsonb #> '{${pathArray(path)}}')`;
  }

  arraySize(path: FieldPath, sizeParamSql: string): string {
    const target = this.jsonbTarget(path);
    return `(jsonb_typeof(${target}) = 'array' AND jsonb_array_length(${target}) = ${sizeParamSql})`;
  }

  arrayAll(path: FieldPath, values: JsonValue[], params: unknown[]): string {
    const target = this.jsonbTarget(path);
    const checks = values.map((item) => {
      const idx = params.push(JSON.stringify([item]));
      return `(${target} @> ($${idx})::jsonb)`;
    });
    return `(jsonb_typeof(${target}) = 'array' AND ${checks.join(" AND ")})`;
  }

  selectValueExpr(paths: FieldPath[], valueCol?: string): string {
    const col = valueCol ? quoteIdentifier(valueCol) : this.column;
    const parts: string[] = [
      `jsonb_typeof((${col})::jsonb) = 'object'`,
      `CASE WHEN jsonb_typeof((${col})::jsonb) = 'object' THEN NULL ELSE ${col} END`,
    ];
    for (const p of paths) {
      const target = `((${col})::jsonb #> '{${pathArray(p)}}')`;
      parts.push(`${target} IS NOT NULL`);
      parts.push(target);
    }
    return `jsonb_build_array(${parts.join(", ")})`;
  }

  sortTarget(path: FieldPath, sortType?: SortValueType): SortTargetExpr {
    if (path.sourceKind === "column" && path.segments.length === 0) {
      const isJsonCol = this.jsonColumns?.has(path.source) === true;
      return {
        expr: quoteIdentifier(path.source),
        ...(isJsonCol ? { wrapParam: (p) => `(${p})::jsonb` } : {}),
        formatParam: (v) =>
          isJsonCol || (v !== null && typeof v === "object") ? JSON.stringify(v) : v,
      };
    }
    if (sortType === "number") {
      return { expr: this.scalarAt(path, 0) };
    }
    if (sortType === "boolean") {
      return { expr: this.scalarAt(path, true) };
    }
    if (sortType === "string") {
      return { expr: this.scalarAt(path, "") };
    }
    const target = this.jsonbTarget(path);
    return {
      expr: `NULLIF(${target}, 'null'::jsonb)`,
      wrapParam: (p) => `(${p})::jsonb`,
      formatParam: (v) => JSON.stringify(v),
    };
  }
}

/** `profile.age` -> `profile,age` for the `#>> '{...}'` text path operator. */
function pathArray(path: FieldPath): string {
  return path.segments
    .map((segment) => {
      if ("index" in segment) {
        if (!Number.isSafeInteger(segment.index) || segment.index < 0) {
          throw new Error(`Invalid array index in JSON path: ${String(segment.index)}`);
        }
        return String(segment.index);
      }
      const key = segment.key;
      if (/^[A-Za-z0-9_$-]+$/.test(key) && key.toLowerCase() !== "null") {
        return key.replace(/'/g, "''");
      }
      const escaped = key.replace(/\\/g, "\\\\").replace(/"/g, '\\"').replace(/'/g, "''");
      return `"${escaped}"`;
    })
    .join(",");
}

/** `profile.age` -> `'profile','age'` for jsonb_extract_path(...) arguments. */
function pathLiterals(path: FieldPath): string {
  return path.segments
    .map((segment) => {
      if ("index" in segment) {
        if (!Number.isSafeInteger(segment.index) || segment.index < 0) {
          throw new Error(`Invalid array index in JSON path: ${String(segment.index)}`);
        }
        return `'${segment.index}'`;
      }
      return `'${segment.key.replace(/'/g, "''")}'`;
    })
    .join(", ");
}

function quoteIdentifier(value: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(value)) throw new Error(`Invalid identifier: ${value}`);
  return `"${value}"`;
}
