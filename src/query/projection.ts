// Shared JSON field projection & SQL/Mongo pushdown reconstruction helpers.

import type { FieldPath } from "./ast.js";
import { parsePath } from "./parser.js";
import { serializeFast } from "../core/serializer.js";
import { KvdbQueryError } from "../core/errors.js";

const DANGEROUS_KEYS = new Set(["__proto__", "constructor", "prototype"]);
const MAX_SELECT_PATHS = 64;

/** Parse and validate an array of dotted field paths for query projection (`select`). */
export function parseSelectPaths(select?: string[]): FieldPath[] | undefined {
  if (!select || select.length === 0) return undefined;
  if (select.length > MAX_SELECT_PATHS) {
    throw new KvdbQueryError(`Too many select paths (${select.length}); maximum allowed is ${MAX_SELECT_PATHS}`);
  }
  return select.map((field) => parsePath(field));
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
      dst[k] = value;
    } else {
      const nextSeg = path.segments[i + 1]!;
      if (!("key" in nextSeg)) {
        dst[k] = value;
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
        if (!Array.isArray(src) || seg.index < 0 || seg.index >= src.length) {
          found = false;
          break;
        }
        src = src[seg.index];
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
  const arr =
    typeof rawProjection === "string"
      ? (JSON.parse(rawProjection) as unknown[])
      : (rawProjection as unknown[]);
  if (!Array.isArray(arr) || arr.length < 2) {
    return "{}";
  }
  const isObject = Boolean(arr[0]);
  if (!isObject) {
    const rawNonObj = arr[1];
    return typeof rawNonObj === "string" ? rawNonObj : serializeFast(rawNonObj);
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
  for (const p of paths) {
    const dotted = p.segments
      .map((s) => ("index" in s ? String(s.index) : s.key))
      .join(".");
    if (dotted.length > 0) {
      projection[`doc.${dotted}`] = 1;
    }
  }
  return projection;
}
