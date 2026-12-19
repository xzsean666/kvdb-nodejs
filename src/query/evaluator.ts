// In-memory query AST evaluator.
//
// Allows backends without native JSON query engines (e.g., Redis, in-memory stores)
// to execute compiled QueryNode ASTs with 100% semantic fidelity.

import type { QueryNode, FieldPath, SortSpec } from "./ast.js";
import type { JsonValue } from "../types/json.js";

export function evaluateQuery(node: QueryNode, doc: unknown): boolean {
  switch (node.kind) {
    case "true":
      return true;
    case "and":
      return node.children.every((child) => evaluateQuery(child, doc));
    case "or":
      return node.children.some((child) => evaluateQuery(child, doc));
    case "nor":
      return !node.children.some((child) => evaluateQuery(child, doc));
    case "not":
      return !evaluateQuery(node.child, doc);
    case "exists": {
      const { exists } = extractValue(doc, node.path);
      return exists === node.value;
    }
    case "cmp": {
      const { exists, value: actual } = extractValue(doc, node.path);
      return evaluateCompare(node.op, actual, exists, node.value);
    }
    case "elemMatch": {
      const { exists, value: actual } = extractValue(doc, node.path);
      if (!exists || !Array.isArray(actual)) return false;
      return actual.some((elem) => evaluateQuery(node.child, elem));
    }
  }
}

export function sortDocuments<T extends { value: unknown }>(
  items: T[],
  sortSpecs?: SortSpec[],
): T[] {
  if (!sortSpecs || sortSpecs.length === 0 || items.length <= 1) return items;
  const decorated = items.map((item, idx) => ({
    item,
    idx,
    keys: sortSpecs.map((spec) => extractValue(item.value, spec.path).value),
  }));
  decorated.sort((a, b) => {
    for (let i = 0; i < sortSpecs.length; i++) {
      const cmp = compareValues(a.keys[i], b.keys[i]);
      if (cmp !== 0) {
        return sortSpecs[i]!.direction === "asc" ? cmp : -cmp;
      }
    }
    return a.idx - b.idx;
  });
  return decorated.map((d) => d.item);
}

function extractValue(
  doc: unknown,
  path: FieldPath,
): { exists: boolean; value: unknown } {
  let curr = doc;
  if (path.sourceKind === "column") {
    if (curr === null || typeof curr !== "object" || !Object.prototype.hasOwnProperty.call(curr, path.source)) {
      return { exists: false, value: undefined };
    }
    curr = (curr as Record<string, unknown>)[path.source];
  }
  for (const seg of path.segments) {
    if (curr === null || typeof curr !== "object") {
      return { exists: false, value: undefined };
    }
    if ("key" in seg) {
      if (!Object.prototype.hasOwnProperty.call(curr, seg.key)) {
        return { exists: false, value: undefined };
      }
      curr = (curr as Record<string, unknown>)[seg.key];
    } else if ("index" in seg) {
      if (!Array.isArray(curr)) {
        return { exists: false, value: undefined };
      }
      const idx = seg.index < 0 ? curr.length + seg.index : seg.index;
      if (idx < 0 || idx >= curr.length) {
        return { exists: false, value: undefined };
      }
      curr = curr[idx];
    }
  }
  return { exists: true, value: curr };
}

function evaluateCompare(
  op: string,
  actual: unknown,
  exists: boolean,
  target: JsonValue,
): boolean {
  switch (op) {
    case "$eq":
      if (!exists) return target === null || target === undefined;
      return isEqual(actual, target);
    case "$ne":
      if (!exists) return target !== null && target !== undefined;
      return !isEqual(actual, target);
    case "$gt":
      return (
        exists &&
        ((typeof actual === "number" && typeof target === "number" && actual > target) ||
          (typeof actual === "string" && typeof target === "string" && actual > target) ||
          (typeof actual === "boolean" && typeof target === "boolean" && actual > target))
      );
    case "$gte":
      return (
        exists &&
        ((typeof actual === "number" && typeof target === "number" && actual >= target) ||
          (typeof actual === "string" && typeof target === "string" && actual >= target) ||
          (typeof actual === "boolean" && typeof target === "boolean" && actual >= target))
      );
    case "$lt":
      return (
        exists &&
        ((typeof actual === "number" && typeof target === "number" && actual < target) ||
          (typeof actual === "string" && typeof target === "string" && actual < target) ||
          (typeof actual === "boolean" && typeof target === "boolean" && actual < target))
      );
    case "$lte":
      return (
        exists &&
        ((typeof actual === "number" && typeof target === "number" && actual <= target) ||
          (typeof actual === "string" && typeof target === "string" && actual <= target) ||
          (typeof actual === "boolean" && typeof target === "boolean" && actual <= target))
      );
    case "$in":
      if (!Array.isArray(target)) return false;
      if (!exists) return target.some((val) => val === null || val === undefined);
      return target.some((val) => isEqual(actual, val));
    case "$nin":
      if (!Array.isArray(target)) return true;
      if (!exists) return !target.some((val) => val === null || val === undefined);
      return !target.some((val) => isEqual(actual, val));
    case "$startsWith":
      return exists && typeof actual === "string" && typeof target === "string" && actual.startsWith(target);
    case "$contains":
      return exists && typeof actual === "string" && typeof target === "string" && actual.includes(target);
    case "$like":
      return exists && typeof actual === "string" && typeof target === "string" && matchSqlLike(actual, target);
    case "$size":
      return exists && Array.isArray(actual) && typeof target === "number" && actual.length === target;
    case "$all":
      return (
        exists &&
        Array.isArray(actual) &&
        Array.isArray(target) &&
        target.length > 0 &&
        target.every((item) => actual.some((elem) => isEqual(elem, item)))
      );
    default:
      return false;
  }
}

/** Linear-time SQL LIKE matcher (`%` = 0+ chars, `_` = 1 Unicode code point), immune to ReDoS. */
function matchSqlLike(text: string, pattern: string): boolean {
  const textChars = Array.from(text);
  const patternChars = Array.from(pattern);
  let ti = 0;
  let pi = 0;
  let starIdx = -1;
  let matchIdx = 0;

  while (ti < textChars.length) {
    const pch = patternChars[pi];
    if (pch === "%") {
      while (patternChars[pi + 1] === "%") pi++;
      starIdx = pi++;
      matchIdx = ti;
    } else if (pch === "_" || pch === textChars[ti]) {
      pi++;
      ti++;
    } else if (starIdx !== -1) {
      pi = starIdx + 1;
      ti = ++matchIdx;
    } else {
      return false;
    }
  }
  while (patternChars[pi] === "%") pi++;
  return pi === patternChars.length;
}

function isEqual(a: unknown, b: unknown, seen = new WeakSet<object>(), depth = 0): boolean {
  if (Object.is(a, b)) return true;
  if (a === null || b === null || typeof a !== "object" || typeof b !== "object") {
    return a === b;
  }
  if (depth > 64) return false;
  if (a instanceof Date || b instanceof Date) {
    return a instanceof Date && b instanceof Date && a.getTime() === b.getTime();
  }
  if (a instanceof RegExp || b instanceof RegExp) {
    return a instanceof RegExp && b instanceof RegExp && a.source === b.source && a.flags === b.flags;
  }
  if (Array.isArray(a) !== Array.isArray(b)) return false;
  if (seen.has(a) || seen.has(b)) return false;
  seen.add(a);
  seen.add(b);
  try {
    if (Array.isArray(a) && Array.isArray(b)) {
      if (a.length !== b.length) return false;
      for (let i = 0; i < a.length; i++) {
        if (!isEqual(a[i], b[i], seen, depth + 1)) return false;
      }
      return true;
    }
    const objA = a as Record<string, unknown>;
    const objB = b as Record<string, unknown>;
    const keysA = Object.keys(objA);
    const keysB = Object.keys(objB);
    if (keysA.length !== keysB.length) return false;
    for (const k of keysA) {
      if (!Object.prototype.hasOwnProperty.call(objB, k)) return false;
      if (!isEqual(objA[k], objB[k], seen, depth + 1)) return false;
    }
    return true;
  } finally {
    seen.delete(a);
    seen.delete(b);
  }
}

function typeRank(v: unknown): number {
  if (v === undefined || v === null) return 0;
  if (typeof v === "boolean") return 1;
  if (typeof v === "number") return Number.isNaN(v) ? 0 : 2;
  if (typeof v === "string") return 3;
  return 4;
}

function toCanonicalJson(value: unknown): string {
  try {
    return stringifyCanonical(value, new WeakSet<object>(), 0);
  } catch {
    return "";
  }
}

function stringifyCanonical(value: unknown, seen: WeakSet<object>, depth: number): string {
  if (depth > 64) {
    throw new Error("max depth exceeded");
  }
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value) ?? "";
  }
  if (value instanceof Date) {
    return JSON.stringify(Number.isNaN(value.getTime()) ? null : value.toISOString());
  }
  if (value instanceof RegExp) {
    return JSON.stringify(value.toString());
  }
  if (seen.has(value)) {
    throw new Error("circular reference");
  }
  seen.add(value);
  try {
    if (Array.isArray(value)) {
      return `[${value.map((item) => stringifyCanonical(item, seen, depth + 1)).join(",")}]`;
    }
    const record = value as Record<string, unknown>;
    const keys = Object.keys(record).sort();
    const parts: string[] = [];
    for (const k of keys) {
      const v = record[k];
      if (v === undefined) continue;
      parts.push(`${JSON.stringify(k)}:${stringifyCanonical(v, seen, depth + 1)}`);
    }
    return `{${parts.join(",")}}`;
  } finally {
    seen.delete(value);
  }
}

function compareValues(a: unknown, b: unknown): number {
  if (a === b) return 0;
  const ra = typeRank(a);
  const rb = typeRank(b);
  if (ra !== rb) return ra - rb;
  if (ra === 0) return 0;
  if (ra === 1) return a === b ? 0 : a ? 1 : -1;
  if (ra === 2) return (a as number) - (b as number);
  if (ra === 3) return (a as string) < (b as string) ? -1 : 1;
  const sa = toCanonicalJson(a);
  const sb = toCanonicalJson(b);
  return sa < sb ? -1 : sa > sb ? 1 : 0;
}
