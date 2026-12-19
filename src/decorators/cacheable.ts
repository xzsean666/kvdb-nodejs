// @Cacheable / @CacheClear — TC39 standard method decorators (docs/SPEC.md §9).
//
// These delegate to Cache.wrap()/delete() — they add no caching logic of their
// own, they only compute a key and call the cache engine. A cache must be
// available either via `options.cache` or a process-wide default set with
// setDefaultCache().
//
// Requires TC39 standard decorators (TS 5.x default). Do NOT enable
// experimentalDecorators — the legacy signature is incompatible (AGENTS.md §7).

import type { Cache } from "../cache/cache.js";
import { resolveKey } from "./cache-key.js";
import type { CacheKeyBuilder } from "./cache-key.js";
import { KvdbConfigError } from "../core/errors.js";

let defaultCache: Cache | undefined;

/** Set the cache used by decorators that don't specify one. */
export function setDefaultCache(cache: Cache): void {
  defaultCache = cache;
}

/** Clear the process-wide default cache reference (mainly for tests). */
export function clearDefaultCache(): void {
  defaultCache = undefined;
}

function requireCache(explicit: Cache | undefined): Cache {
  const cache = explicit ?? defaultCache;
  if (cache === undefined) {
    throw new KvdbConfigError(
      "No cache available for the decorator. Pass { cache } or call setDefaultCache(cache).",
    );
  }
  return cache;
}

export interface CacheableOptions {
  cache?: Cache;
  ttlMs?: number;
  refreshThreshold?: number;
  cacheKey?: string | CacheKeyBuilder;
}

const uniqueSymbolIds = new WeakMap<symbol, number>();
let nextSymbolId = 0;
let nextPrivateMethodId = 0;

function formatSymbol(sym: symbol): string {
  const globalKey = Symbol.keyFor(sym);
  if (globalKey !== undefined) {
    return `for:${JSON.stringify(globalKey)}`;
  }
  let id = uniqueSymbolIds.get(sym);
  if (id === undefined) {
    id = ++nextSymbolId;
    uniqueSymbolIds.set(sym, id);
  }
  return `uniq:${String(sym)}#${id}`;
}

function formatMethodName(name: string | symbol, isPrivate: boolean): string {
  if (isPrivate) {
    const id = ++nextPrivateMethodId;
    const label = typeof name === "string" ? name : formatSymbol(name);
    return `priv:${id}:${label}`;
  }
  if (typeof name === "string") return `pub:${name}`;
  return `sym:${formatSymbol(name)}`;
}

function assertMethodDecoratorContext(
  context: unknown,
): asserts context is ClassMethodDecoratorContext {
  if (
    typeof context !== "object" ||
    context === null ||
    (context as { kind?: unknown }).kind !== "method"
  ) {
    throw new KvdbConfigError(
      "@Cacheable/@CacheClear require TC39 standard method decorators (TS 5.x default). Disable experimentalDecorators.",
    );
  }
}

function validateCacheKeyOption(
  cacheKey: unknown,
  required: boolean,
): asserts cacheKey is string | CacheKeyBuilder | undefined {
  if (!required && cacheKey === undefined) return;
  if (typeof cacheKey !== "string" && typeof cacheKey !== "function") {
    throw new KvdbConfigError(
      required
        ? "@CacheClear requires cacheKey to be a string or a function (args, thisArg) => string"
        : "cacheKey option must be a string or a function (args, thisArg) => string",
    );
  }
}

/** Cache the result of an (async) method, keyed by class+method+arguments. */
export function Cacheable(options: CacheableOptions = {}) {
  validateCacheKeyOption(options.cacheKey, false);
  return function <This, Args extends unknown[], Return>(
    target: (this: This, ...args: Args) => Return,
    context: ClassMethodDecoratorContext<This, (this: This, ...args: Args) => Return>,
  ): (this: This, ...args: Args) => Promise<Awaited<Return>> {
    assertMethodDecoratorContext(context);
    const methodName = formatMethodName(context.name, Boolean(context.private));
    const isStatic = Boolean(context.static);
    return async function (this: This, ...args: Args): Promise<Awaited<Return>> {
      const cache = requireCache(options.cache);
      const key = resolveKey(options.cacheKey, this, methodName, args, isStatic);
      return cache.wrap<Awaited<Return>>(
        key,
        () => Promise.resolve(target.apply(this, args)),
        { ttlMs: options.ttlMs, refreshThreshold: options.refreshThreshold },
      );
    };
  };
}

export interface CacheClearOptions {
  cache?: Cache;
  /**
   * Key (or builder) to evict. Usually required: to clear another method's
   * entries the key must match how that method was cached (the default key
   * embeds the other method's name, so an explicit value is normally needed).
   */
  cacheKey: string | CacheKeyBuilder;
}

/** Run the method, then evict a cache key. */
export function CacheClear(options: CacheClearOptions) {
  validateCacheKeyOption(options?.cacheKey, true);
  return function <This, Args extends unknown[], Return>(
    target: (this: This, ...args: Args) => Return,
    context: ClassMethodDecoratorContext<This, (this: This, ...args: Args) => Return>,
  ): (this: This, ...args: Args) => Promise<Awaited<Return>> {
    assertMethodDecoratorContext(context);
    const methodName = formatMethodName(context.name, Boolean(context.private));
    const isStatic = Boolean(context.static);
    return async function (this: This, ...args: Args): Promise<Awaited<Return>> {
      const cache = requireCache(options.cache);
      const key = resolveKey(options.cacheKey, this, methodName, args, isStatic);
      const result = (await target.apply(this, args)) as Awaited<Return>;
      await cache.delete(key);
      return result;
    };
  };
}
