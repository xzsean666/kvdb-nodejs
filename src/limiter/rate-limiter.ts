// High-performance Sliding Window Rate Limiter (docs/SPEC.md §20)
import type { KVDB } from "../core/kvdb.js";
import type { Table } from "../core/table.js";
import { KvdbConnectionError, KvdbRateLimitError } from "../core/errors.js";
import type { RateLimiterOptions, RateLimitResult } from "./types.js";

const DEFAULT_LIMITER_TABLE = "_kvdb_rate_limits";
const MAX_CONTENTION_RETRIES = 5;

export class RateLimiter {
  private readonly table: Table<number>;
  readonly options: Readonly<RateLimiterOptions>;

  constructor(db: KVDB, options: RateLimiterOptions) {
    if (!Number.isSafeInteger(options.windowMs) || options.windowMs <= 0) {
      throw new KvdbRateLimitError("RateLimiter windowMs must be a positive safe integer");
    }
    if (!Number.isFinite(options.limit) || options.limit <= 0) {
      throw new KvdbRateLimitError("RateLimiter limit must be a positive finite number");
    }
    this.options = { ...options };
    this.table = db.table<number>(options.tableName ?? DEFAULT_LIMITER_TABLE, {
      autoBatch: false,
      cache: false,
      internal: true,
    });
  }

  private windowKeys(key: string, curWindow: number): { curKey: string; prevKey: string } {
    const w = this.options.windowMs;
    const prevWindow = curWindow - w;
    return {
      curKey: `${key}:${w}:${curWindow}`,
      prevKey: `${key}:${w}:${prevWindow}`,
    };
  }

  /**
   * Consume tokens from the rate limit bucket.
   */
  async consume(key: string, tokens: number = 1): Promise<RateLimitResult> {
    if (typeof tokens !== "number" || !Number.isFinite(tokens) || tokens <= 0) {
      throw new KvdbRateLimitError("RateLimiter tokens must be a positive finite number");
    }
    const driver = await this.table.getDriver();
    const windowMs = this.options.windowMs;
    const now = Date.now();
    const curWindow = Math.floor(now / windowMs) * windowMs;
    const { curKey, prevKey } = this.windowKeys(key, curWindow);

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
      return {
        allowed,
        limit: this.options.limit,
        remaining: Math.max(0, this.options.limit - current),
        resetMs: windowMs - elapsed,
        current,
      };
    }

    for (let attempt = 0; attempt <= MAX_CONTENTION_RETRIES; attempt++) {
      const attemptNow = attempt === 0 ? now : Date.now();
      const attemptCurWindow = Math.floor(attemptNow / windowMs) * windowMs;
      const keys = attempt === 0 ? { curKey, prevKey } : this.windowKeys(key, attemptCurWindow);

      // Read previous window counter
      const prevVal = (await this.table.get(keys.prevKey)) ?? 0;

      // Atomically check limit and increment current window counter only if allowed
      let rejectedResult: RateLimitResult | undefined;
      try {
        const curVal = await this.table.update(
          keys.curKey,
          (curr) => {
            const next = (curr ?? 0) + tokens;
            const candidate = this.buildResult(attemptNow, attemptCurWindow, prevVal, next);
            if (!candidate.allowed) {
              rejectedResult = candidate;
              throw new Error("__KVDB_RATE_LIMITED__");
            }
            return next;
          },
          { upsert: true, ttlMs: windowMs * 2 },
        );
        return this.buildResult(attemptNow, attemptCurWindow, prevVal, curVal);
      } catch (err: unknown) {
        const msg = err instanceof Error ? err.message : undefined;
        if (msg === "__KVDB_RATE_LIMITED__" && rejectedResult) {
          return rejectedResult;
        }
        const isContention =
          err instanceof KvdbConnectionError && err.message.includes("write contention");
        if (isContention && attempt < MAX_CONTENTION_RETRIES) {
          await new Promise((resolve) => setTimeout(resolve, 5 + Math.random() * 10));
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
    const now = Date.now();
    const windowMs = this.options.windowMs;
    const curWindow = Math.floor(now / windowMs) * windowMs;
    const { curKey, prevKey } = this.windowKeys(key, curWindow);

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
      current: estimated,
    };
  }

  /**
   * Reset rate limit state for a given key.
   */
  async reset(key: string): Promise<void> {
    const now = Date.now();
    const windowMs = this.options.windowMs;
    const curWindow = Math.floor(now / windowMs) * windowMs;
    const { curKey, prevKey } = this.windowKeys(key, curWindow);
    await this.table.deleteMany([curKey, prevKey]);
  }
}
