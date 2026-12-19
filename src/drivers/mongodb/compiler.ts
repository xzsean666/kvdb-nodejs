// AST -> MongoDB query compiler (docs/ARCHITECTURE.md KD-2).
//
// MongoDB is not SQL, so it does not use the shared SqlDialect; instead the same
// backend-agnostic QueryNode AST is lowered to a native Mongo filter object. The
// AST maps almost 1:1 to Mongo operators — the main work is prefixing stored
// fields (we keep the queryable document under `doc`) and translating the AST's
// expression-level `not` into a top-level `$nor`.

import type { QueryNode, FieldPath, SortSpec } from "../../query/ast.js";
import type { JsonValue } from "../../types/json.js";
import { KvdbQueryError } from "../../core/errors.js";

/** The queryable copy of each value lives under this field (see the driver). */
const FIELD_PREFIX = "doc.";
const MAX_LIKE_PATTERN_LENGTH = 1024;
const MAX_LIKE_WILDCARD_SEGMENTS = 12;

export function compileMongoFilter(node: QueryNode): Record<string, unknown> {
  return compile(node, FIELD_PREFIX);
}

export function compileMongoSort(sort: SortSpec[]): Record<string, 1 | -1> {
  const result: Record<string, 1 | -1> = {};
  for (const spec of sort) {
    result[resolveField(spec.path, FIELD_PREFIX)] = spec.direction === "desc" ? -1 : 1;
  }
  return result;
}

function compile(node: QueryNode, prefix: string): Record<string, unknown> {
  switch (node.kind) {
    case "true":
      return {};
    case "and":
      if (node.children.length === 0) return {};
      return { $and: node.children.map((child) => compile(child, prefix)) };
    case "or":
      if (node.children.length === 0) return { _id: { $exists: false } };
      return { $or: node.children.map((child) => compile(child, prefix)) };
    case "nor":
      if (node.children.length === 0) return {};
      return { $nor: node.children.map((child) => compile(child, prefix)) };
    case "not":
      return { $nor: [compile(node.child, prefix)] };
    case "cmp":
      return compileCompare(node.op, resolveField(node.path, prefix), node.value);
    case "exists":
      return { [resolveField(node.path, prefix)]: { $exists: node.value } };
    case "elemMatch":
      // Inner conditions are relative to the array element (no field prefix).
      return { [resolveField(node.path, prefix)]: { $elemMatch: compile(node.child, "") } };
  }
}

function resolveField(path: FieldPath, prefix: string): string {
  if (path.sourceKind === "column") {
    if (path.segments.length === 0) return path.source;
    return `${path.source}.${renderPath(path)}`;
  }
  return prefix + renderPath(path);
}

function containsOperatorKeys(
  value: unknown,
  seen = new WeakSet<object>(),
  depth = 0,
): boolean {
  if (depth > 64 || value === null || typeof value !== "object") return false;
  if (seen.has(value)) return false;
  seen.add(value);
  try {
    if (Array.isArray(value)) return value.some((item) => containsOperatorKeys(item, seen, depth + 1));
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      if (k.startsWith("$") || containsOperatorKeys(v, seen, depth + 1)) return true;
    }
    return false;
  } finally {
    seen.delete(value);
  }
}

function compileCompare(op: string, field: string, value: JsonValue): Record<string, unknown> {
  // $eq is expressed as a bare equality unless the value object contains $-prefixed keys
  // (which MongoDB would misinterpret as query operators if left unwrapped).
  if (op === "$eq") {
    return containsOperatorKeys(value) ? { [field]: { $eq: value } } : { [field]: value };
  }
  if (op === "$startsWith") {
    return { [field]: { $type: "string", $regex: `^${escapeMongoRegex(String(value))}` } };
  }
  if (op === "$contains") {
    return { [field]: { $type: "string", $regex: escapeMongoRegex(String(value)) } };
  }
  if (op === "$like") {
    const raw = String(value);
    if (raw.length > MAX_LIKE_PATTERN_LENGTH) {
      throw new KvdbQueryError(
        `$like pattern exceeds maximum length of ${MAX_LIKE_PATTERN_LENGTH} characters`,
      );
    }
    const collapsed = raw.replace(/%+/g, "%");
    const wildcardCount = (collapsed.match(/%/g) ?? []).length;
    if (wildcardCount > MAX_LIKE_WILDCARD_SEGMENTS) {
      throw new KvdbQueryError(
        `$like pattern exceeds maximum of ${MAX_LIKE_WILDCARD_SEGMENTS} '%' wildcard segments`,
      );
    }
    let regexStr = "^";
    for (const ch of collapsed) {
      if (ch === "%") regexStr += ".*";
      else if (ch === "_") regexStr += ".";
      else regexStr += escapeMongoRegex(ch);
    }
    regexStr += "$";
    return { [field]: { $type: "string", $regex: regexStr, $options: "s" } };
  }
  if (op === "$size") {
    return { [field]: { $size: value } };
  }
  if (op === "$all") {
    const arr = Array.isArray(value) ? value : [];
    const safeElems = arr.map((item) => (containsOperatorKeys(item) ? { $eq: item } : item));
    return { [field]: { $all: safeElems } };
  }
  return { [field]: { [op]: value } };
}

export function escapeMongoRegex(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/** Render a FieldPath as a Mongo dotted path (array indices are dotted too). */
function renderPath(path: FieldPath): string {
  return path.segments
    .map((segment) => ("index" in segment ? String(segment.index) : segment.key))
    .join(".");
}

