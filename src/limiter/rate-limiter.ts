// High-performance Sliding Window Rate Limiter (docs/SPEC.md §20)
import type { KVDB } from "../core/kvdb.js";
import type { Table } from "../core/table.js";
import { KvdbRateLimitError } from "../core/errors.js";
import type { RateLimiterOptions, RateLimitResult } from "./types.js";

const DEFAULT_LIMITER_TABLE = "_kvdb_rate_limits";

export class RateLimiter {
  private readonly table: Table<number>;
  readonly options: Readonly<RateLimiterOptions>;

  constructor(db: KVDB, options: RateLimiterOptions) {
    if (!Number.isFinite(options.windowMs) || options.windowMs <= 0) {
      throw new Error("RateLimiter windowMs must be greater than 0");
    }
    if (!Number.isFinite(options.limit) || options.limit <= 0) {
      throw new Error("RateLimiter limit must be greater than 0");
    }
    this.options = { ...options };
    this.table = db.table<number>(options.tableName ?? DEFAULT_LIMITER_TABLE, {
      autoBatch: false,
      cache: false,
      internal: true,
    });
  }

  /**
   * Consume tokens from the rate limit bucket.
   */
  async consume(key: string, tokens: number = 1): Promise<RateLimitResult> {
    if (typeof tokens !== "number" || !Number.isFinite(tokens) || tokens <= 0) {
      throw new KvdbRateLimitError("RateLimiter tokens must be a positive finite number");
    }
    const now = Date.now();
    const windowMs = this.options.windowMs;
    const curWindow = Math.floor(now / windowMs) * windowMs;
    const prevWindow = curWindow - windowMs;
    const curKey = `${key}:${curWindow}`;
    const prevKey = `${key}:${prevWindow}`;

    // Read previous window counter
    const prevVal = (await this.table.get(prevKey)) ?? 0;

    // Atomically increment current window counter with double-window TTL
    const curVal = await this.table.increment(curKey, tokens, {
      ttlMs: windowMs * 2,
    });

    return this.buildResult(now, curWindow, prevVal, curVal);
  }

  /**
   * Check current consumption without consuming tokens.
   */
  async check(key: string): Promise<RateLimitResult> {
    const now = Date.now();
    const windowMs = this.options.windowMs;
    const curWindow = Math.floor(now / windowMs) * windowMs;
    const prevWindow = curWindow - windowMs;
    const curKey = `${key}:${curWindow}`;
    const prevKey = `${key}:${prevWindow}`;

    const [prevValRaw, curValRaw] = await Promise.all([
      this.table.get(prevKey),
      this.table.get(curKey),
    ]);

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
    const estimated = Math.floor(prevVal * weight + curVal);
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
    const prevWindow = curWindow - windowMs;
    await Promise.all([
      this.table.delete(`${key}:${curWindow}`),
      this.table.delete(`${key}:${prevWindow}`),
    ]);
  }
}
