// Shared JSON field projection & SQL/Mongo pushdown reconstruction helpers.

import type { FieldPath } from "./ast.js";
import { parsePath } from "./parser.js";
import { serializeFast } from "../core/serializer.js";
import { KvdbQueryError } from "../core/errors.js";

const DANGEROUS_KEYS = new Set(["__proto__", "constructor", "prototype"]);
const MAX_SELECT_PATHS = 64;
const MAX_ARRAY_INDEX = 10_000;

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

function cloneProjectedContainer(value: unknown): unknown {
  if (value === null || typeof value !== "object") return value;
  if (Array.isArray(value)) return value.map(cloneProjectedContainer);
  const copy: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
    if (DANGEROUS_KEYS.has(k)) continue;
    copy[k] = cloneProjectedContainer(v);
  }
  return copy;
}

/** Insert a value at `path` into an output plain object while blocking prototype pollution. */
export function setProjectedValue(
  out: Record<string, unknown>,
  path: FieldPath,
  value: unknown,
): void {
  let dst: Record<string, unknown> = out;
  for (let i = 0; i < path.segments.length; i++) {
    const seg = path.segments[i]!;
    if (!("key" in seg)) break;
    const k = seg.key;
    if (DANGEROUS_KEYS.has(k)) break;
    if (i === path.segments.length - 1) {
      dst[k] = cloneProjectedContainer(value);
    } else {
      const nextSeg = path.segments[i + 1]!;
      if (!("key" in nextSeg)) {
        // Guard against negative or huge sparse array indices
        if (
          !Number.isSafeInteger(nextSeg.index) ||
          nextSeg.index < 0 ||
          nextSeg.index > MAX_ARRAY_INDEX
        ) {
          break;
        }
        // Array element projection: place at requested index or preserve existing array slot
        if (!Array.isArray(dst[k])) {
          dst[k] = [];
        }
        const arr = dst[k] as unknown[];
        if (i + 1 === path.segments.length - 1) {
          arr[nextSeg.index] = cloneProjectedContainer(value);
        } else {
          if (typeof arr[nextSeg.index] !== "object" || arr[nextSeg.index] === null) {
            arr[nextSeg.index] = {};
          }
          dst = arr[nextSeg.index] as Record<string, unknown>;
          i++;
          continue;
        }
        break;
      }
      if (
        !Object.prototype.hasOwnProperty.call(dst, k) ||
        typeof dst[k] !== "object" ||
        dst[k] === null ||
        Array.isArray(dst[k])
      ) {
        dst[k] = {};
      }
      dst = dst[k] as Record<string, unknown>;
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
