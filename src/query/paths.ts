// Collect the JSON field paths referenced by a query AST.
//
// Used by the optional auto-index feature (core/auto-index.ts) to learn which
// paths are queried often enough to deserve an index. Kept separate from the
// compiler so it has one clear job: AST -> list of dotted path strings.

import type { FieldPath, QueryNode, SortSpec } from "./ast.js";

function formatFieldPath(path: FieldPath): string {
  if (path.sourceKind === "column" && path.segments.length > 0) {
    const suffix = path.segments
      .map((segment) => ("index" in segment ? String(segment.index) : segment.key))
      .join(".");
    return `${path.source}.${suffix}`;
  }
  return path.source;
}

export function collectFieldPaths(node: QueryNode, sort?: SortSpec[]): string[] {
  const paths = new Set<string>();
  walk(node, paths);
  for (const spec of sort ?? []) paths.add(formatFieldPath(spec.path));
  return Array.from(paths);
}

function walk(node: QueryNode, out: Set<string>): void {
  switch (node.kind) {
    case "and":
    case "or":
    case "nor":
      for (const child of node.children) walk(child, out);
      return;
    case "not":
      walk(node.child, out);
      return;
    case "elemMatch":
      out.add(formatFieldPath(node.path));
      return;
    case "cmp":
    case "exists":
      out.add(formatFieldPath(node.path));
      return;
    case "true":
      return;
  }
}
