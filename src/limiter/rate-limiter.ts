// High-performance Sliding Window Rate Limiter (docs/SPEC.md §20)
import type { KVDB } from "../core/kvdb.js";
import type { Table } from "../core/table.js";
import { KvdbRateLimitError, isWriteContentionError } from "../core/errors.js";
import type { RateLimiterOptions, RateLimitResult } from "./types.js";

const DEFAULT_LIMITER_TABLE = "_kvdb_rate_limits";
const MAX_CONTENTION_RETRIES = 5;

const RATE_LIMITED = Symbol("kvdb.rateLimiter.limited");
const WINDOW_ROLLED = Symbol("kvdb.rateLimiter.windowRolled");

function escapeHashTag(key: string): string {
  return key.replace(/[%{}]/g, (ch) => {
    if (ch === "%") return "%25";
    return ch === "{" ? "%7B" : "%7D";
  });
}

export class RateLimiter {
  private readonly table: Table<number>;
  private readonly keyPrefix: string;
  readonly options: Readonly<RateLimiterOptions>;

  constructor(db: KVDB, options: RateLimiterOptions) {
    if (!Number.isSafeInteger(options.windowMs) || options.windowMs <= 0) {
      throw new KvdbRateLimitError("RateLimiter windowMs must be a positive safe integer");
    }
    if (!Number.isFinite(options.limit) || options.limit <= 0) {
      throw new KvdbRateLimitError("RateLimiter limit must be a positive finite number");
    }
    if (options.prefix !== undefined && typeof options.prefix !== "string") {
      throw new KvdbRateLimitError("RateLimiter prefix must be a string");
    }
    this.options = { ...options };
    this.keyPrefix = options.prefix ?? "";
    this.table = db.table<number>(options.tableName ?? DEFAULT_LIMITER_TABLE, {
      autoBatch: false,
      cache: false,
      internal: true,
    });
  }

  private validateKey(key: string): void {
    if (typeof key !== "string" || key.length === 0) {
      throw new KvdbRateLimitError("RateLimiter key must be a non-empty string");
    }
  }

  private windowKeys(
    key: string,
    curWindow: number,
    useHashTag: boolean = false,
  ): { curKey: string; prevKey: string } {
    const w = this.options.windowMs;
    const prevWindow = curWindow - w;
    const namespacedKey = this.keyPrefix ? `${this.keyPrefix}:${key}` : key;
    const prefix = useHashTag ? `{${escapeHashTag(namespacedKey)}}` : namespacedKey;
    return {
      curKey: `${prefix}:${w}:${curWindow}`,
      prevKey: `${prefix}:${w}:${prevWindow}`,
    };
  }

  /**
   * Consume tokens from the rate limit bucket.
   */
  async consume(key: string, tokens: number = 1): Promise<RateLimitResult> {
    this.validateKey(key);
    if (typeof tokens !== "number" || !Number.isFinite(tokens) || tokens <= 0) {
      throw new KvdbRateLimitError("RateLimiter tokens must be a positive finite number");
    }
    const driver = await this.table.getDriver();
    const useHashTag = Boolean(driver.nativeRateLimitConsume);
    const windowMs = this.options.windowMs;
    const now = Date.now();
    const curWindow = Math.floor(now / windowMs) * windowMs;
    const { curKey, prevKey } = this.windowKeys(key, curWindow, useHashTag);

    if (driver.nativeRateLimitConsume) {
      const elapsed = now - curWindow;
      const { allowed, current } = await driver.nativeRateLimitConsume(
        this.table.resolvePhysicalKey(curKey),
        this.table.resolvePhysicalKey(prevKey),
        tokens,
        windowMs,
        this.options.limit,
        elapsed,
      );
      const resetMs = windowMs - elapsed;
      return {
        allowed,
        limit: this.options.limit,
        remaining: Math.max(0, this.options.limit - current),
        resetMs,
        retryAfterMs: allowed ? 0 : Math.max(1, Math.ceil(resetMs)),
        current,
      };
    }

    for (let attempt = 0; attempt <= MAX_CONTENTION_RETRIES; attempt++) {
      const attemptNow = attempt === 0 ? now : Date.now();
      const attemptCurWindow = Math.floor(attemptNow / windowMs) * windowMs;
      const keys = attempt === 0 ? { curKey, prevKey } : this.windowKeys(key, attemptCurWindow, useHashTag);

      // Read previous window counter
      const prevVal = (await this.table.get(keys.prevKey)) ?? 0;

      // Atomically check limit and increment current window counter only if allowed
      let rejectedResult: RateLimitResult | undefined;
      try {
        const curVal = await this.table.update(
          keys.curKey,
          (curr) => {
            if (
              Math.floor(Date.now() / windowMs) * windowMs !== attemptCurWindow &&
              attempt < MAX_CONTENTION_RETRIES
            ) {
              throw WINDOW_ROLLED;
            }
            const currentBefore = curr ?? 0;
            const next = currentBefore + tokens;
            const candidate = this.buildResult(attemptNow, attemptCurWindow, prevVal, next);
            if (!candidate.allowed) {
              // Report actual pre-rejection consumption, never counting unconsumed tokens.
              const retryAfterMs = this.computeRetryAfterMs(
                attemptNow,
                attemptCurWindow,
                prevVal,
                currentBefore,
                tokens,
                candidate.resetMs,
              );
              rejectedResult = {
                ...this.buildResult(attemptNow, attemptCurWindow, prevVal, currentBefore),
                allowed: false,
                remaining: 0,
                retryAfterMs,
              };
              throw RATE_LIMITED;
            }
            return next;
          },
          { upsert: true, ttlMs: windowMs * 2 },
        );
        return this.buildResult(attemptNow, attemptCurWindow, prevVal, curVal);
      } catch (err: unknown) {
        if (err === RATE_LIMITED && rejectedResult) {
          return rejectedResult;
        }
        if (err === WINDOW_ROLLED) {
          continue;
        }
        if (isWriteContentionError(err) && attempt < MAX_CONTENTION_RETRIES) {
          await new Promise<void>((resolve) => {
            const timer = setTimeout(resolve, 5 + Math.random() * 10);
            timer.unref?.();
          });
          continue;
        }
        throw err;
      }
    }
    throw new KvdbRateLimitError("RateLimiter failed due to excessive write contention");
  }

  /**
   * Check current consumption without consuming tokens.
   */
  async check(key: string): Promise<RateLimitResult> {
    this.validateKey(key);
    const driver = await this.table.getDriver();
    const useHashTag = Boolean(driver.nativeRateLimitConsume);
    const now = Date.now();
    const windowMs = this.options.windowMs;
    const curWindow = Math.floor(now / windowMs) * windowMs;
    const { curKey, prevKey } = this.windowKeys(key, curWindow, useHashTag);

    const [prevValRaw, curValRaw] = await this.table.getMany([prevKey, curKey]);

    return this.buildResult(now, curWindow, prevValRaw ?? 0, curValRaw ?? 0);
  }

  private buildResult(
    now: number,
    curWindow: number,
    prevVal: number,
    curVal: number,
  ): RateLimitResult {
    const windowMs = this.options.windowMs;
    const elapsed = now - curWindow;
    const weight = Math.max(0, 1 - elapsed / windowMs);
    const estimated = prevVal * weight + curVal;
    const allowed = estimated <= this.options.limit;
    const remaining = Math.max(0, this.options.limit - estimated);
    const resetMs = windowMs - elapsed;

    return {
      allowed,
      limit: this.options.limit,
      remaining,
      resetMs,
      retryAfterMs: allowed ? 0 : Math.max(1, Math.ceil(resetMs)),
      current: estimated,
    };
  }

  private computeRetryAfterMs(
    now: number,
    curWindow: number,
    prevVal: number,
    curVal: number,
    tokens: number,
    resetMs: number,
  ): number {
    const windowMs = this.options.windowMs;
    const elapsed = now - curWindow;
    // When current window alone still has capacity, waiting for previous-window decay suffices.
    if (prevVal > 0 && curVal + tokens <= this.options.limit) {
      const targetWeight = (this.options.limit - curVal - tokens) / prevVal;
      const requiredElapsed = windowMs * (1 - targetWeight);
      const waitMs = requiredElapsed - elapsed;
      if (Number.isFinite(waitMs) && waitMs > 0) {
        return Math.min(Math.max(1, Math.ceil(resetMs)), Math.max(1, Math.ceil(waitMs)));
      }
    }
    return Math.max(1, Math.ceil(resetMs));
  }

  /**
   * Reset rate limit state for a given key.
   */
  async reset(key: string): Promise<void> {
    this.validateKey(key);
    const driver = await this.table.getDriver();
    const useHashTag = Boolean(driver.nativeRateLimitConsume);
    const now = Date.now();
    const windowMs = this.options.windowMs;
    const curWindow = Math.floor(now / windowMs) * windowMs;
    const { curKey, prevKey } = this.windowKeys(key, curWindow, useHashTag);
    await this.table.deleteMany([curKey, prevKey]);
  }
}
