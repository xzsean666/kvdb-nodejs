// Shared JSON field projection & SQL/Mongo pushdown reconstruction helpers.

import type { FieldPath } from "./ast.js";
import { parsePath } from "./parser.js";
import { serializeFast } from "../core/serializer.js";
import { KvdbQueryError } from "../core/errors.js";

const DANGEROUS_KEYS = new Set(["__proto__", "constructor", "prototype"]);
const MAX_SELECT_PATHS = 64;
const MAX_ARRAY_INDEX = 10_000;
const MAX_PROJECTION_DEPTH = 64;

function isValidArrayIndex(index: number): boolean {
  return Number.isSafeInteger(index) && index >= 0 && index <= MAX_ARRAY_INDEX;
}

/** Parse and validate an array of dotted field paths for query projection (`select`). */
export function parseSelectPaths(select?: string[]): FieldPath[] | undefined {
  if (!select || select.length === 0) return undefined;
  const isSoftDeleteAppend =
    select.length === MAX_SELECT_PATHS + 1 &&
    select[MAX_SELECT_PATHS] === "_deletedAt" &&
    !select.slice(0, MAX_SELECT_PATHS).includes("_deletedAt");
  if (select.length > MAX_SELECT_PATHS && !isSoftDeleteAppend) {
    throw new KvdbQueryError(
      `Too many select paths (${select.length}); maximum allowed is ${MAX_SELECT_PATHS}`,
    );
  }
  return select.map((field) => {
    const path = parsePath(field);
    for (const seg of path.segments) {
      if (
        "index" in seg &&
        (!Number.isSafeInteger(seg.index) || seg.index < 0 || seg.index > MAX_ARRAY_INDEX)
      ) {
        throw new KvdbQueryError(
          `Array index ${seg.index} out of allowed projection range [0, ${MAX_ARRAY_INDEX}] in select path "${field}"`,
        );
      }
    }
    return path;
  });
}

function cloneProjectedContainer(
  value: unknown,
  seen = new WeakSet<object>(),
  depth = 0,
): unknown {
  if (value === null || typeof value !== "object") return value;
  if (depth > MAX_PROJECTION_DEPTH) {
    throw new KvdbQueryError(
      `Maximum projection nesting depth of ${MAX_PROJECTION_DEPTH} exceeded`,
    );
  }
  const obj = value as object;
  if (seen.has(obj)) {
    throw new KvdbQueryError("Circular reference detected in projected value");
  }
  seen.add(obj);
  try {
    if (Array.isArray(obj)) {
      return obj.map((item) => cloneProjectedContainer(item, seen, depth + 1));
    }
    const copy: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(obj as Record<string, unknown>)) {
      if (DANGEROUS_KEYS.has(k)) continue;
      copy[k] = cloneProjectedContainer(v, seen, depth + 1);
    }
    return copy;
  } finally {
    seen.delete(obj);
  }
}

/** Insert a value at `path` into an output plain object while blocking prototype pollution. */
export function setProjectedValue(
  out: Record<string, unknown>,
  path: FieldPath,
  value: unknown,
): void {
  const segments = path.segments;
  if (segments.length === 0 || !("key" in segments[0]!)) return;
  for (const seg of segments) {
    if ("key" in seg) {
      if (DANGEROUS_KEYS.has(seg.key)) return;
    } else if (!isValidArrayIndex(seg.index)) {
      return;
    }
  }

  let dst: Record<string, unknown> | unknown[] = out;
  for (let i = 0; i < segments.length; i++) {
    const seg = segments[i]!;
    const isLast = i === segments.length - 1;
    const nextIsArray = !isLast && "index" in segments[i + 1]!;

    if ("key" in seg) {
      if (Array.isArray(dst)) return;
      if (isLast) {
        dst[seg.key] = cloneProjectedContainer(value);
        return;
      }
      const existing = Object.prototype.hasOwnProperty.call(dst, seg.key) ? dst[seg.key] : undefined;
      if (nextIsArray) {
        if (!Array.isArray(existing)) dst[seg.key] = [];
        dst = dst[seg.key] as unknown[];
      } else {
        if (typeof existing !== "object" || existing === null || Array.isArray(existing)) {
          dst[seg.key] = {};
        }
        dst = dst[seg.key] as Record<string, unknown>;
      }
    } else {
      if (!Array.isArray(dst)) return;
      if (isLast) {
        dst[seg.index] = cloneProjectedContainer(value);
        return;
      }
      const existing = dst[seg.index];
      if (nextIsArray) {
        if (!Array.isArray(existing)) dst[seg.index] = [];
        dst = dst[seg.index] as unknown[];
      } else {
        if (typeof existing !== "object" || existing === null || Array.isArray(existing)) {
          dst[seg.index] = {};
        }
        dst = dst[seg.index] as Record<string, unknown>;
      }
    }
  }
}

/** Project only `selectPaths` from a parsed value object (non-objects returned unchanged). */
export function projectValue<T>(val: T, selectPaths?: FieldPath[]): T {
  if (!selectPaths || val === null || typeof val !== "object" || Array.isArray(val)) {
    return val;
  }
  const out: Record<string, unknown> = {};
  for (const path of selectPaths) {
    let src: unknown = val;
    let found = true;
    for (const seg of path.segments) {
      if (src === null || typeof src !== "object") {
        found = false;
        break;
      }
      if ("key" in seg) {
        if (!Object.prototype.hasOwnProperty.call(src, seg.key)) {
          found = false;
          break;
        }
        src = (src as Record<string, unknown>)[seg.key];
      } else {
        if (!Array.isArray(src)) {
          found = false;
          break;
        }
        const idx = seg.index < 0 ? src.length + seg.index : seg.index;
        if (idx < 0 || idx >= src.length) {
          found = false;
          break;
        }
        src = src[idx];
      }
    }
    if (found) {
      setProjectedValue(out, path, src);
    }
  }
  return out as T;
}

/**
 * Reconstruct a canonical/fast serialized JSON value from an SQL driver projection tuple:
 * `[isObjectFlag, rawValueIfNotObject, exists0, val0, exists1, val1, ...]`.
 */
export function reconstructProjectedValueJson(
  rawProjection: unknown,
  selectPaths: FieldPath[],
): string {
  let arr: unknown;
  if (typeof rawProjection === "string") {
    try {
      arr = JSON.parse(rawProjection);
    } catch {
      throw new KvdbQueryError("Invalid JSON in projected query row");
    }
  } else {
    arr = rawProjection;
  }
  if (!Array.isArray(arr) || arr.length < 2) {
    return "{}";
  }
  const isObject = Boolean(arr[0]);
  if (!isObject) {
    const rawNonObj = arr[1];
    if (typeof rawNonObj === "string") {
      try {
        JSON.parse(rawNonObj);
        return rawNonObj;
      } catch {
        return serializeFast(rawNonObj);
      }
    }
    return serializeFast(rawNonObj);
  }
  const out: Record<string, unknown> = {};
  for (let i = 0; i < selectPaths.length; i++) {
    const exists = Boolean(arr[2 + i * 2]);
    if (!exists) continue;
    setProjectedValue(out, selectPaths[i]!, arr[3 + i * 2]);
  }
  return serializeFast(out);
}

/** Build a safe MongoDB projection object targeting `doc.<dottedPath>` (+ optional extra columns). */
export function buildMongoDocProjection(
  select?: string[],
  extraFields?: string[],
): Record<string, 1> | undefined {
  const paths = parseSelectPaths(select);
  if (!paths) return undefined;
  const projection: Record<string, 1> = { _id: 1 };
  if (extraFields) {
    for (const f of extraFields) projection[f] = 1;
  }
  const dottedPaths = paths
    .map((p) =>
      p.segments
        .map((s) => ("index" in s ? String(s.index) : s.key))
        .join("."),
    )
    .filter((d) => d.length > 0)
    .sort((a, b) => a.length - b.length);

  const kept: string[] = [];
  for (const dotted of dottedPaths) {
    if (kept.some((parent) => dotted === parent || dotted.startsWith(`${parent}.`))) {
      continue;
    }
    kept.push(dotted);
    projection[`doc.${dotted}`] = 1;
  }
  return projection;
}
