// MySQL SQL dialect for the query compiler (docs/ARCHITECTURE.md §4.2).
//
// MySQL 5.7+ / 8.0+ JSON support:
// - `JSON_UNQUOTE(JSON_EXTRACT(col, '$.path'))` (or `col->>'$.path'`) returns unquoted text.
// - Numeric comparisons cast unquoted text via `(JSON_EXTRACT(...) + 0)` or `CAST(... AS DOUBLE)`
//   to ensure numeric sorting and range semantics rather than lexical.
// - Presence is tested via `JSON_CONTAINS_PATH(col, 'one', '$.path')`.

import type { SqlDialect, SortTargetExpr } from "../../query/compiler.js";
import type { FieldPath, SortValueType } from "../../query/ast.js";
import type { JsonValue } from "../../types/json.js";

export class MysqlDialect implements SqlDialect {
  private readonly column: string;
  private readonly columnTypes?: ReadonlyMap<string, string>;

  constructor(column: string = "value", columnTypes?: ReadonlyMap<string, string>) {
    this.column = column === "value" ? "`value`" : quoteIdentifier(column);
    this.columnTypes = columnTypes;
  }

  scalarAt(path: FieldPath, valueHint?: JsonValue): string {
    if (path.sourceKind === "column") {
      const col = quoteIdentifier(path.source);
      if (path.segments.length === 0) return col;
      const jPath = jsonPath(path);
      return this.renderJsonScalar(col, jPath, valueHint);
    }
    const jPath = jsonPath(path);
    return this.renderJsonScalar(this.column, jPath, valueHint);
  }

  private renderJsonScalar(sourceCol: string, jPath: string, valueHint?: JsonValue): string {
    if (typeof valueHint === "number") {
      return `(CASE WHEN JSON_TYPE(JSON_EXTRACT(${sourceCol}, '${jPath}')) IN ('INTEGER', 'DOUBLE', 'DECIMAL') THEN CAST(JSON_EXTRACT(${sourceCol}, '${jPath}') AS DOUBLE) ELSE NULL END)`;
    }
    if (typeof valueHint === "boolean") {
      return `(CASE WHEN JSON_TYPE(JSON_EXTRACT(${sourceCol}, '${jPath}')) = 'BOOLEAN' THEN (JSON_EXTRACT(${sourceCol}, '${jPath}') = true) ELSE NULL END)`;
    }
    if (typeof valueHint === "string") {
      return `(CASE WHEN JSON_TYPE(JSON_EXTRACT(${sourceCol}, '${jPath}')) = 'STRING' THEN JSON_UNQUOTE(JSON_EXTRACT(${sourceCol}, '${jPath}')) ELSE NULL END)`;
    }
    return `(CASE WHEN JSON_TYPE(JSON_EXTRACT(${sourceCol}, '${jPath}')) = 'NULL' THEN NULL ELSE JSON_UNQUOTE(JSON_EXTRACT(${sourceCol}, '${jPath}')) END)`;
  }

  pathExists(path: FieldPath): string {
    if (path.sourceKind === "column") {
      const col = quoteIdentifier(path.source);
      if (path.segments.length === 0) return `${col} IS NOT NULL`;
      return `JSON_CONTAINS_PATH(${col}, 'one', '${jsonPath(path)}') = 1`;
    }
    return `JSON_CONTAINS_PATH(${this.column}, 'one', '${jsonPath(path)}') = 1`;
  }

  placeholder(): string {
    return "?";
  }

  coerceParam(value: JsonValue): unknown {
    if (typeof value === "boolean") return value ? 1 : 0;
    return value;
  }

  isString(path: FieldPath): string {
    if (path.sourceKind === "column" && path.segments.length === 0) {
      const col = quoteIdentifier(path.source);
      const colType = this.columnTypes?.get(path.source);
      if (colType !== undefined) {
        if (colType === "string") return `${col} IS NOT NULL`;
        if (colType === "json") return `JSON_TYPE(CAST(${col} AS JSON)) = 'STRING'`;
        return "1 = 0";
      }
      return `${col} IS NOT NULL`;
    }
    const sourceCol = path.sourceKind === "column" ? quoteIdentifier(path.source) : this.column;
    return `JSON_TYPE(JSON_EXTRACT(${sourceCol}, '${jsonPath(path)}')) = 'STRING'`;
  }

  private jsonTarget(path: FieldPath): string {
    if (path.sourceKind === "column" && path.segments.length === 0) {
      return `CAST(${quoteIdentifier(path.source)} AS JSON)`;
    }
    const sourceCol = path.sourceKind === "column" ? quoteIdentifier(path.source) : this.column;
    return `JSON_EXTRACT(${sourceCol}, '${jsonPath(path)}')`;
  }

  arraySize(path: FieldPath, sizeParamSql: string): string {
    const target = this.jsonTarget(path);
    return `(JSON_TYPE(${target}) = 'ARRAY' AND JSON_LENGTH(${target}) = ${sizeParamSql})`;
  }

  arrayAll(path: FieldPath, values: JsonValue[], params: unknown[]): string {
    const target = this.jsonTarget(path);
    const checks = values.map((item) => {
      params.push(JSON.stringify(item));
      return `JSON_CONTAINS(${target}, CAST(? AS JSON)) = 1`;
    });
    return `(JSON_TYPE(${target}) = 'ARRAY' AND ${checks.join(" AND ")})`;
  }

  selectValueExpr(paths: FieldPath[], valueCol?: string): string {
    const col = valueCol ? quoteIdentifier(valueCol) : this.column;
    const parts: string[] = [
      `JSON_TYPE(CAST(${col} AS JSON)) = 'OBJECT'`,
      `CASE WHEN JSON_TYPE(CAST(${col} AS JSON)) = 'OBJECT' THEN NULL ELSE ${col} END`,
    ];
    for (const p of paths) {
      const jp = jsonPath(p);
      parts.push(`JSON_CONTAINS_PATH(${col}, 'one', '${jp}') = 1`);
      parts.push(`JSON_EXTRACT(${col}, '${jp}')`);
    }
    return `JSON_ARRAY(${parts.join(", ")})`;
  }

  sortTarget(path: FieldPath, sortType?: SortValueType): SortTargetExpr {
    if (path.sourceKind === "column" && path.segments.length === 0) {
      const col = quoteIdentifier(path.source);
      if (this.columnTypes?.get(path.source) === "json") {
        return {
          expr: `NULLIF(CAST(${col} AS JSON), CAST('null' AS JSON))`,
          wrapParam: (p) => `CAST(${p} AS JSON)`,
          formatParam: (v) => JSON.stringify(v),
        };
      }
      return { expr: col };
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
    const target = this.jsonTarget(path);
    return {
      expr: `NULLIF(${target}, CAST('null' AS JSON))`,
      wrapParam: (p) => `CAST(${p} AS JSON)`,
      formatParam: (v) => JSON.stringify(v),
    };
  }
}

function quoteIdentifier(value: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(value)) throw new Error(`Invalid identifier: ${value}`);
  return `\`${value}\``;
}

/** Render a FieldPath as a MySQL JSON path string, e.g. `$.profile.age` / `$.tags[0]` / `$."user-name"`. */
function jsonPath(path: FieldPath): string {
  let result = "$";
  for (const segment of path.segments) {
    if ("index" in segment) {
      if (!Number.isSafeInteger(segment.index) || segment.index < 0) {
        throw new Error(`Invalid array index in JSON path: ${String(segment.index)}`);
      }
      result += `[${segment.index}]`;
    } else {
      if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(segment.key)) {
        result += `.${segment.key}`;
      } else {
        const safeKey = segment.key
          .replace(/\\/g, "\\\\")
          .replace(/"/g, '\\"');
        result += `."${safeKey}"`;
      }
    }
  }
  return result.replace(/\\/g, "\\\\").replace(/'/g, "''");
}
