// SQLite SQL dialect for the query compiler (docs/ARCHITECTURE.md §4.2).
//
// SQLite's json_extract returns the JSON value already converted to a SQL type
// (numbers as INTEGER/REAL, strings as TEXT, true/false as 1/0, JSON null as
// SQL NULL), so numeric and string comparisons work without explicit casts.
// json_type returns NULL only when the path is absent, which gives us a clean
// presence test that distinguishes "missing" from "present but null".

import type { SqlDialect, SortTargetExpr } from "../../query/compiler.js";
import type { FieldPath, SortValueType } from "../../query/ast.js";
import type { JsonValue } from "../../types/json.js";
import { stableStringify } from "../../core/serializer.js";

export class SqliteDialect implements SqlDialect {
  private readonly column: string;
  private readonly table?: string;
  constructor(column: string = "value", tableName?: string) {
    this.column = column === "value" ? "value" : quoteIdentifier(column);
    this.table = tableName ? quoteIdentifier(tableName) : undefined;
  }

  scalarAt(path: FieldPath): string {
    if (path.sourceKind === "column") {
      const col = quoteIdentifier(path.source);
      if (path.segments.length === 0) return col;
      return `json_extract(${col}, '${jsonPath(path)}')`;
    }
    return `json_extract(${this.column}, '${jsonPath(path)}')`;
  }

  pathExists(path: FieldPath): string {
    if (path.sourceKind === "column") {
      const col = quoteIdentifier(path.source);
      if (path.segments.length === 0) return `${col} IS NOT NULL`;
      return `json_type(${col}, '${jsonPath(path)}') IS NOT NULL`;
    }
    return `json_type(${this.column}, '${jsonPath(path)}') IS NOT NULL`;
  }


  placeholder(): string {
    return "?";
  }

  coerceParam(value: JsonValue): unknown {
    if (typeof value === "boolean") return value ? 1 : 0;
    return value;
  }

  isString(path: FieldPath): string {
    return `typeof(${this.scalarAt(path)}) = 'text'`;
  }

  isNumber(path: FieldPath): string {
    if (path.sourceKind === "column" && path.segments.length === 0) {
      return `typeof(${quoteIdentifier(path.source)}) IN ('integer', 'real')`;
    }
    return `json_type(${this.jsonTargetArgs(path, false)}) IN ('integer', 'real')`;
  }

  isBoolean(path: FieldPath): string {
    if (path.sourceKind === "column" && path.segments.length === 0) {
      // Physical boolean columns are stored as SQLite INTEGER 0/1.
      return "1=1";
    }
    return `json_type(${this.jsonTargetArgs(path, false)}) IN ('true', 'false')`;
  }

  private jsonTargetArgs(path: FieldPath, qualifyTable = false): string {
    const baseCol = path.sourceKind === "column" ? quoteIdentifier(path.source) : `"${this.column.replace(/"/g, "")}"`;
    const qualified = qualifyTable && this.table ? `${this.table}.${baseCol}` : (path.sourceKind === "column" ? quoteIdentifier(path.source) : this.column);
    if (path.sourceKind === "column" && path.segments.length === 0) {
      return qualified;
    }
    return `${qualified}, '${jsonPath(path)}'`;
  }

  arraySize(path: FieldPath, sizeParamSql: string): string {
    const args = this.jsonTargetArgs(path, false);
    return `(json_type(${args}) = 'array' AND json_array_length(${args}) = ${sizeParamSql})`;
  }

  arrayAll(path: FieldPath, values: JsonValue[], params: unknown[]): string {
    const args = this.jsonTargetArgs(path, true);
    const typeArgs = this.jsonTargetArgs(path, false);
    const checks = values.map((item) => {
      if (item === null) {
        return `EXISTS (SELECT 1 FROM json_each(${args}) AS je WHERE je.type = 'null')`;
      }
      if (typeof item === "boolean") {
        return `EXISTS (SELECT 1 FROM json_each(${args}) AS je WHERE je.type = '${item ? "true" : "false"}')`;
      }
      if (typeof item === "number") {
        params.push(item);
        return `EXISTS (SELECT 1 FROM json_each(${args}) AS je WHERE je.type IN ('integer', 'real') AND je.value = ?)`;
      }
      if (typeof item === "string") {
        params.push(item);
        return `EXISTS (SELECT 1 FROM json_each(${args}) AS je WHERE je.type = 'text' AND je.value = ?)`;
      }
      params.push(stableStringify(item));
      return `EXISTS (SELECT 1 FROM json_each(${args}) AS je WHERE je.type IN ('object', 'array') AND json(je.value) = json(?))`;
    });
    return `(json_type(${typeArgs}) = 'array' AND ${checks.join(" AND ")})`;
  }

  selectValueExpr(paths: FieldPath[], valueCol?: string): string {
    const col = valueCol ? quoteIdentifier(valueCol) : this.column;
    const parts: string[] = [
      `json_type(${col}) = 'object'`,
      `CASE WHEN json_type(${col}) = 'object' THEN NULL ELSE ${col} END`,
    ];
    for (const p of paths) {
      const jp = jsonPath(p);
      parts.push(`json_type(${col}, '${jp}') IS NOT NULL`);
      parts.push(
        `CASE WHEN json_type(${col}, '${jp}') = 'true' THEN json('true') ` +
          `WHEN json_type(${col}, '${jp}') = 'false' THEN json('false') ` +
          `WHEN json_type(${col}, '${jp}') IN ('object', 'array') THEN json(json_extract(${col}, '${jp}')) ` +
          `ELSE json_extract(${col}, '${jp}') END`,
      );
    }
    return `json_array(${parts.join(", ")})`;
  }

  sortTarget(path: FieldPath, sortType?: SortValueType): SortTargetExpr {
    if (path.sourceKind === "column" && path.segments.length === 0) {
      return { expr: quoteIdentifier(path.source) };
    }
    if (sortType === "number") {
      const args = this.jsonTargetArgs(path, false);
      return {
        expr: `(CASE WHEN json_type(${args}) IN ('integer', 'real') THEN json_extract(${args}) ELSE NULL END)`,
      };
    }
    if (sortType === "boolean") {
      const args = this.jsonTargetArgs(path, false);
      return {
        expr: `(CASE WHEN json_type(${args}) IN ('true', 'false') THEN json_extract(${args}) ELSE NULL END)`,
      };
    }
    if (sortType === "string") {
      const args = this.jsonTargetArgs(path, false);
      return {
        expr: `(CASE WHEN json_type(${args}) = 'text' THEN json_extract(${args}) ELSE NULL END)`,
      };
    }
    return { expr: this.scalarAt(path) };
  }
}

function quoteIdentifier(value: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(value)) throw new Error(`Invalid identifier: ${value}`);
  return `\"${value}\"`;
}

/** Render a FieldPath as a SQLite JSON path string, e.g. `$.profile.age` / `$.tags[0]` / `$."user-name"`. */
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
  return result.replace(/'/g, "''");
}
