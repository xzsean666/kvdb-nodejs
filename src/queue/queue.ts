// Queue — persistent, zero-dependency, crash-resilient task queue (docs/AI/tasks/TASK-028-QUEUE.md).

import { randomUUID } from "node:crypto";
import type { KVDB } from "../core/kvdb.js";
import type { Table } from "../core/table.js";
import type { TableSchema, PhysicalRecord } from "../core/table-schema.js";
import { KvdbQueueError, KvdbConfigError } from "../core/errors.js";
import { getNextCronTime } from "../schedule/cron-parser.js";
import type { CronOrInterval, ScheduledJob, ScheduleOptions } from "../schedule/types.js";
import type {
  Job,
  JobState,
  JobOptions,
  JobData,
  QueueOptions,
  QueueStats,
  BackoffOptions,
} from "./types.js";

export interface QueueColumns extends Record<string, unknown> {
  state: JobState;
  priority: number;
  runAt: number;
  attempts: number;
  maxAttempts: number;
  lockToken?: string | null;
  lockExpiresAt?: number | null;
  createdAt: number;
  updatedAt: number;
}

const QUEUE_COLUMNS = {
  state: { type: "string", index: true },
  priority: { type: "integer", index: true, default: 0 },
  runAt: { type: "integer", index: true, default: 0 },
  attempts: { type: "integer", default: 0 },
  maxAttempts: { type: "integer", default: 3 },
  lockToken: { type: "string", nullable: true },
  lockExpiresAt: { type: "integer", nullable: true, index: true },
  createdAt: { type: "integer" },
  updatedAt: { type: "integer" },
} as const;

const JOB_NOT_FOUND = Symbol("kvdb.queue.jobNotFound");
const JOB_ALREADY_CLAIMED = Symbol("kvdb.queue.alreadyClaimed");
const LEASE_RELEASE_SKIP = Symbol("kvdb.queue.leaseReleaseSkip");
const HEARTBEAT_INVALID = Symbol("kvdb.queue.heartbeatInvalid");

export const QUEUE_TABLE_SCHEMA: TableSchema<QueueColumns> = {
  primaryKey: { name: "id", type: "string" },
  columns: QUEUE_COLUMNS,
  keys: QUEUE_COLUMNS,
  indexes: [
    { name: "queue_poll_idx", columns: ["state", "runAt", "priority"] },
    { name: "queue_clean_idx", columns: ["state", "updatedAt"] },
  ],
};

export class Queue<Payload = unknown, Result = unknown> {
  private readonly defaultVisibilityTimeoutMs: number;
  private readonly defaultMaxAttempts: number;
  private readonly defaultBackoff: BackoffOptions;
  private readonly table: Table<JobData<Payload, Result>, QueueColumns>;

  constructor(
    readonly name: string,
    private readonly db: KVDB,
    options: QueueOptions = {},
  ) {
    this.defaultVisibilityTimeoutMs = options.defaultVisibilityTimeoutMs ?? 30_000;
    this.defaultMaxAttempts = options.defaultMaxAttempts ?? 3;
    this.defaultBackoff = options.defaultBackoff ?? { type: "exponential", delayMs: 1000 };

    this.table = this.db.table<JobData<Payload, Result>, QueueColumns>(
      `_kvdb_queue_${name}`,
      {
        schema: QUEUE_TABLE_SCHEMA,
        autoBatch: false, // Strict transactional isolation for lease polling
        cache: false,
        internal: true,
      },
    );
  }

  /**
   * Push a job into the queue.
   */
  async push(payload: Payload, options: JobOptions = {}): Promise<Job<Payload, Result>> {
    const now = Date.now();
    const id = options.jobId ?? randomUUID();
    const priority = options.priority ?? 0;
    const delayMs = options.delayMs ?? 0;
    const runAt = now + delayMs;
    const state: JobState = delayMs > 0 ? "delayed" : "waiting";
    const maxAttempts = options.maxAttempts ?? this.defaultMaxAttempts;
    const backoff = options.backoff ?? this.defaultBackoff;

    const data: JobData<Payload, Result> = {
      id,
      payload,
      backoff,
      removeOnComplete: options.removeOnComplete,
    };

    const columns: QueueColumns = {
      state,
      priority,
      runAt,
      attempts: 0,
      maxAttempts,
      lockToken: null,
      lockExpiresAt: null,
      createdAt: now,
      updatedAt: now,
    };

    if (options.jobId !== undefined) {
      let existingJob: Job<Payload, Result> | undefined;
      await this.table.updateRecord(id, (current) => {
        if (
          current &&
          (current.columns.state === "waiting" ||
            current.columns.state === "delayed" ||
            current.columns.state === "active")
        ) {
          existingJob = this.toJob({
            key: id,
            value: current.value,
            columns: current.columns,
          });
          return {
            value: current.value,
            columns: current.columns,
          };
        }
        return { value: data, columns };
      });
      if (existingJob) return existingJob;
    } else {
      await this.table.set(id, data, { keys: columns });
    }

    return {
      id,
      state,
      priority,
      runAt,
      attempts: 0,
      maxAttempts,
      createdAt: now,
      updatedAt: now,
      payload,
    };
  }

  /**
   * Push multiple jobs in a single batch.
   */
  async pushMany(
    items: Array<{ payload: Payload; options?: JobOptions }>,
  ): Promise<Job<Payload, Result>[]> {
    if (items.length === 0) return [];
    const now = Date.now();
    const candidates = items.map((item) => {
      const opts = item.options ?? {};
      const id = opts.jobId ?? randomUUID();
      return { item, opts, id, explicitId: opts.jobId !== undefined };
    });

    const explicitIds = Array.from(
      new Set(candidates.filter((c) => c.explicitId).map((c) => c.id)),
    );
    const existingByKey = new Map<string, Job<Payload, Result>>();
    if (explicitIds.length > 0) {
      const existingRecords = await this.table.findRecords({
        where: { id: { $in: explicitIds } },
      });
      for (const rec of existingRecords) {
        const st = rec.columns.state;
        if (st === "waiting" || st === "delayed" || st === "active") {
          existingByKey.set(String(rec.key), this.toJob(rec));
        }
      }
    }

    const toWrite: Array<{ key: string; value: JobData<Payload, Result>; keys: QueueColumns }> = [];
    const results: Job<Payload, Result>[] = [];

    for (const { item, opts, id, explicitId } of candidates) {
      if (explicitId) {
        const existing = existingByKey.get(id);
        if (existing) {
          results.push(existing);
          continue;
        }
      }

      const priority = opts.priority ?? 0;
      const delayMs = opts.delayMs ?? 0;
      const runAt = now + delayMs;
      const state: JobState = delayMs > 0 ? "delayed" : "waiting";
      const maxAttempts = opts.maxAttempts ?? this.defaultMaxAttempts;
      const backoff = opts.backoff ?? this.defaultBackoff;

      const data: JobData<Payload, Result> = {
        id,
        payload: item.payload,
        backoff,
        removeOnComplete: opts.removeOnComplete,
      };

      const columns: QueueColumns = {
        state,
        priority,
        runAt,
        attempts: 0,
        maxAttempts,
        lockToken: null,
        lockExpiresAt: null,
        createdAt: now,
        updatedAt: now,
      };

      const job: Job<Payload, Result> = {
        id,
        state,
        priority,
        runAt,
        attempts: 0,
        maxAttempts,
        createdAt: now,
        updatedAt: now,
        payload: item.payload,
      };

      toWrite.push({ key: id, value: data, keys: columns });
      results.push(job);
      if (explicitId) {
        existingByKey.set(id, job);
      }
    }

    if (toWrite.length > 0) {
      await this.table.setMany(toWrite);
    }

    return results;
  }

  /**
   * Pop the next ready job and atomically acquire a processing lease (visibility timeout).
   */
  async pop(options: { visibilityTimeoutMs?: number } = {}): Promise<Job<Payload, Result> | undefined> {
    const visibilityMs = options.visibilityTimeoutMs ?? this.defaultVisibilityTimeoutMs;
    const now = Date.now();

    // Query candidates ready for execution
    const candidates = await this.table.findRecords({
      where: {
        $or: [
          { state: "waiting", runAt: { $lte: now } },
          { state: "delayed", runAt: { $lte: now } },
          { state: "active", lockExpiresAt: { $lte: now } }, // Recover expired lease
        ],
      },
      sort: [
        { path: "priority", direction: "asc" },
        { path: "runAt", direction: "asc" },
        { path: "createdAt", direction: "asc" },
      ],
      limit: 25,
    });

    for (const record of candidates) {
      const jobId = String(record.key);
      const lockToken = randomUUID();
      let deadLettered = false;

      try {
        const updated = await this.table.updateRecord(jobId, (current) => {
          if (!current) {
            throw JOB_NOT_FOUND;
          }
          const updateNow = Date.now();
          const lockExpiresAt = updateNow + visibilityMs;
          const rec = current.columns;
          const isExpiredLease =
            rec.state === "active" && typeof rec.lockExpiresAt === "number" && rec.lockExpiresAt <= updateNow;
          const isClaimable =
            rec.state === "waiting" ||
            rec.state === "delayed" ||
            isExpiredLease;

          if (!isClaimable) {
            throw JOB_ALREADY_CLAIMED;
          }

          const currentAttempts = rec.attempts ?? 0;
          const maxAttempts = rec.maxAttempts ?? this.defaultMaxAttempts;
          if (isExpiredLease && currentAttempts >= maxAttempts) {
            deadLettered = true;
            return {
              value: {
                ...current.value,
                error: "Job exceeded maxAttempts after lease expiration",
              },
              columns: {
                state: "failed",
                lockToken: null,
                lockExpiresAt: null,
                updatedAt: updateNow,
              },
            };
          }

          return {
            value: current.value,
            columns: {
              state: "active",
              lockToken,
              lockExpiresAt,
              attempts: currentAttempts + 1,
              updatedAt: updateNow,
            },
          };
        });

        if (deadLettered) {
          await this.triggerNextSchedule(jobId);
          continue;
        }

        // Proactively schedule next recurring occurrence on claim so a crashed worker cannot break the cron chain
        await this.triggerNextSchedule(jobId);

        return this.toJob({
          key: jobId,
          value: updated.value,
          columns: updated.columns,
        });
      } catch (err) {
        if (err === JOB_NOT_FOUND || err === JOB_ALREADY_CLAIMED) {
          continue;
        }
        throw err;
      }
    }

    return undefined;
  }

  /**
   * Acknowledge successful completion of a job.
   */
  async ack(jobId: string, lockToken: string, result?: Result): Promise<boolean> {
    const now = Date.now();
    let shouldDelete = false;
    let found = true;

    await this.table.updateRecord(jobId, (current) => {
      if (!current) {
        found = false;
        throw JOB_NOT_FOUND;
      }
      if (current.columns.lockToken !== lockToken) {
        throw new KvdbQueueError(`Cannot ack job "${jobId}": lock token mismatch or lease expired`);
      }
      shouldDelete = Boolean(current.value.removeOnComplete);
      return {
        value: {
          ...current.value,
          result,
          error: undefined,
          stack: undefined,
        },
        columns: {
          state: "completed",
          lockToken: null,
          lockExpiresAt: null,
          updatedAt: now,
        },
      };
    }).catch((err: unknown) => {
      if (err === JOB_NOT_FOUND) {
        found = false;
        return;
      }
      throw err;
    });

    if (!found) return false;

    if (shouldDelete) {
      return this.table.delete(jobId);
    }
    return true;
  }

  /**
   * Release a claimed job back to waiting state without consuming an attempt (e.g., on worker shutdown).
   */
  async releaseLease(jobId: string, lockToken: string): Promise<boolean> {
    const now = Date.now();
    try {
      await this.table.updateRecord(jobId, (current) => {
        if (!current || current.columns.lockToken !== lockToken || current.columns.state !== "active") {
          throw LEASE_RELEASE_SKIP;
        }
        return {
          value: current.value,
          columns: {
            state: "waiting",
            attempts: Math.max(0, (current.columns.attempts ?? 1) - 1),
            lockToken: null,
            lockExpiresAt: null,
            updatedAt: now,
          },
        };
      });
      return true;
    } catch (err) {
      if (err === LEASE_RELEASE_SKIP) return false;
      throw err;
    }
  }

  /**
   * Reject / fail a job. Triggers backoff retry or marks as failed if maxAttempts exceeded.
   */
  async nack(jobId: string, lockToken: string, error?: Error | string): Promise<boolean> {
    const now = Date.now();
    const errMessage = error instanceof Error ? error.message : (error ?? "Job execution failed");
    const errStack = error instanceof Error ? error.stack : undefined;
    let found = true;
    let willRetry = false;

    await this.table.updateRecord(jobId, (current) => {
      if (!current) {
        found = false;
        throw JOB_NOT_FOUND;
      }
      if (current.columns.lockToken !== lockToken) {
        throw new KvdbQueueError(`Cannot nack job "${jobId}": lock token mismatch or lease expired`);
      }

      const attempts = current.columns.attempts ?? 1;
      const maxAttempts = current.columns.maxAttempts ?? this.defaultMaxAttempts;

      if (attempts >= maxAttempts) {
        willRetry = false;
        return {
          value: {
            ...current.value,
            error: errMessage,
            stack: errStack,
          },
          columns: {
            state: "failed",
            lockToken: null,
            lockExpiresAt: null,
            updatedAt: now,
          },
        };
      }

      willRetry = true;
      const backoff = current.value.backoff ?? this.defaultBackoff;
      const delay = calculateBackoff(backoff, attempts);
      return {
        value: {
          ...current.value,
          error: errMessage,
          stack: errStack,
        },
        columns: {
          state: "delayed",
          runAt: now + delay,
          lockToken: null,
          lockExpiresAt: null,
          updatedAt: now,
        },
      };
    }).catch((err: unknown) => {
      if (err === JOB_NOT_FOUND) {
        found = false;
        return;
      }
      throw err;
    });

    if (!found) return false;
    return willRetry;
  }

  /**
   * Extend the visibility timeout lease for a currently processing job.
   */
  async heartbeat(jobId: string, lockToken: string, extendMs?: number): Promise<boolean> {
    const now = Date.now();
    const duration = extendMs ?? this.defaultVisibilityTimeoutMs;
    try {
      await this.table.updateRecord(jobId, (current) => {
        if (
          !current ||
          current.columns.state !== "active" ||
          current.columns.lockToken !== lockToken ||
          (typeof current.columns.lockExpiresAt === "number" && current.columns.lockExpiresAt <= now)
        ) {
          throw HEARTBEAT_INVALID;
        }
        return {
          value: current.value,
          columns: {
            lockExpiresAt: now + duration,
            updatedAt: now,
          },
        };
      });
      return true;
    } catch (err) {
      if (err === HEARTBEAT_INVALID) {
        return false;
      }
      throw err;
    }
  }

  /**
   * Get a job by ID.
   */
  async getJob(jobId: string): Promise<Job<Payload, Result> | undefined> {
    const record = await this.table.getRecord(jobId);
    return record ? this.toJob(record) : undefined;
  }

  /**
   * Get queue statistics by state using high-performance native database count aggregation.
   */
  async getStats(_options: { limit?: number } = {}): Promise<QueueStats> {
    const states: JobState[] = ["waiting", "active", "delayed", "completed", "failed"];
    const stats: QueueStats = {
      waiting: 0,
      active: 0,
      delayed: 0,
      completed: 0,
      failed: 0,
      total: 0,
    };

    const grouped = await this.table.countByColumn("state");
    if (grouped) {
      for (const s of states) {
        const c = grouped[s] ?? 0;
        stats[s] = c;
        stats.total += c;
      }
      return stats;
    }

    const counts = await Promise.all(
      states.map((s) => this.table.count({ where: { state: s } })),
    );

    for (let i = 0; i < states.length; i++) {
      const s = states[i]!;
      const c = counts[i]!;
      stats[s] = c;
      stats.total += c;
    }

    return stats;
  }

  /**
   * Re-queue failed jobs back to waiting.
   */
  async retryFailed(jobId?: string, options: { limit?: number } = {}): Promise<number> {
    const now = Date.now();
    const buildRetryReset = (
      currentValue: JobData<Payload, Result>,
      currentColumns: Partial<QueueColumns>,
    ) => ({
      value: { ...currentValue, error: undefined, stack: undefined },
      keys: {
        ...currentColumns,
        state: "waiting" as JobState,
        runAt: now,
        attempts: 0,
        lockToken: null,
        lockExpiresAt: null,
        updatedAt: now,
      },
    });

    if (jobId) {
      const record = await this.table.getRecord(jobId);
      if (record && record.columns.state === "failed") {
        const next = buildRetryReset(record.value, record.columns);
        await this.table.update(jobId, () => next.value, { keys: next.keys });
        return 1;
      }
      return 0;
    }

    const limit = options.limit ?? 500;
    const failedRecords = await this.table.findRecords({
      where: { state: "failed" },
      select: ["_id"],
      limit,
    });
    if (failedRecords.length === 0) return 0;

    let retried = 0;
    const BATCH_SIZE = 50;
    for (let i = 0; i < failedRecords.length; i += BATCH_SIZE) {
      const slice = failedRecords.slice(i, i + BATCH_SIZE);
      const outcomes = await Promise.all(
        slice.map(async (r) => {
          try {
            await this.table.updateRecord(String(r.key), (current) => {
              if (!current || current.columns.state !== "failed") {
                throw JOB_ALREADY_CLAIMED;
              }
              const next = buildRetryReset(current.value, current.columns);
              return { value: next.value, columns: next.keys };
            });
            return 1;
          } catch (err) {
            if (err === JOB_ALREADY_CLAIMED) return 0;
            throw err;
          }
        }),
      );
      for (const n of outcomes) retried += n;
    }

    return retried;
  }

  /**
   * Clean old completed or failed jobs with batch chunking protection.
   */
  async clean(options: { olderThanMs?: number; states?: JobState[]; limit?: number } = {}): Promise<number> {
    const olderThanMs = options.olderThanMs ?? 86_400_000; // default 24h
    const targetStates = options.states ?? ["completed", "failed"];
    const cutoff = Date.now() - olderThanMs;
    const limit = options.limit ?? 1000;

    let totalDeleted = 0;
    while (true) {
      const toClean = await this.table.findRecords({
        where: {
          $and: [
            { state: { $in: targetStates } },
            { updatedAt: { $lte: cutoff } },
          ],
        },
        select: ["_id"],
        limit,
      });

      if (toClean.length === 0) break;
      const deleted = await this.table.deleteMany(toClean.map((r) => r.key));
      totalDeleted += deleted;
      if (toClean.length < limit || options.limit !== undefined) {
        break;
      }
    }

    return totalDeleted;
  }

  /**
   * Register a distributed recurring schedule (standard 5-field Cron or interval).
   * Automatically enqueues the next delayed run into the queue.
   */
  async schedule(
    name: string,
    cronOrInterval: CronOrInterval,
    payload: Payload,
    options: ScheduleOptions = {},
  ): Promise<ScheduledJob<Payload>> {
    const now = Date.now();
    let cron: string | undefined;
    let everyMs: number | undefined;

    if (typeof cronOrInterval === "string") {
      cron = cronOrInterval;
    } else {
      cron = cronOrInterval.cron;
      everyMs = cronOrInterval.everyMs;
    }

    if (!cron && (!everyMs || everyMs <= 0)) {
      throw new KvdbConfigError("Schedule requires a valid cron expression or positive everyMs interval");
    }

    let nextRunAt: number;
    if (cron) {
      nextRunAt = getNextCronTime(cron, now);
    } else {
      nextRunAt = now + everyMs!;
    }

    const scheduledJob: ScheduledJob<Payload> = {
      name,
      queue: this.name,
      cron,
      everyMs,
      payload,
      options,
      nextRunAt,
      createdAt: now,
    };

    const scheduleTable = this.db.table<ScheduledJob<Payload>>("_kvdb_schedules", {
      autoBatch: false,
      cache: false,
      internal: true,
    });
    await scheduleTable.set(`${this.name}:${name}`, scheduledJob);

    // Enqueue the delayed job with deterministic jobId to prevent duplicates
    const jobId = `sched:${this.name}:${name}:${nextRunAt}`;
    await this.push(payload, {
      ...options,
      jobId,
      delayMs: Math.max(0, nextRunAt - now),
    });

    return scheduledJob;
  }

  /**
   * Remove a recurring schedule.
   */
  async unschedule(name: string): Promise<boolean> {
    const scheduleTable = this.db.table<ScheduledJob<Payload>>("_kvdb_schedules", {
      autoBatch: false,
      cache: false,
      internal: true,
    });
    const deleted = await scheduleTable.delete(`${this.name}:${name}`);
    try {
      const schedPrefix = `sched:${this.name}:${name}:`;
      const candidates = await this.table.findRecords({
        where: { state: { $in: ["delayed", "waiting"] } },
      });
      const toCancel = candidates
        .filter((r) => String(r.key).startsWith(schedPrefix))
        .map((r) => r.key);
      if (toCancel.length > 0) {
        await this.table.deleteMany(toCancel);
      }
    } catch {
      // Best-effort cancellation of future queued occurrences
    }
    return deleted;
  }

  /**
   * List all registered schedules for this queue.
   */
  async listScheduled(): Promise<ScheduledJob<Payload>[]> {
    const scheduleTable = this.db.table<ScheduledJob<Payload>>("_kvdb_schedules", {
      autoBatch: false,
      cache: false,
      internal: true,
    });
    const records = await scheduleTable.getByPrefix(`${this.name}:`);
    return records
      .filter((r) => r.value && r.value.queue === this.name)
      .map((r) => r.value);
  }

  private async triggerNextSchedule(jobId: string): Promise<void> {
    const prefix = `sched:${this.name}:`;
    if (!jobId.startsWith(prefix)) return;
    const lastColon = jobId.lastIndexOf(":");
    const scheduleName = lastColon > prefix.length ? jobId.slice(prefix.length, lastColon) : "";
    if (!scheduleName) return;

    try {
      const scheduleTable = this.db.table<ScheduledJob<Payload> & { lastTriggeredJobId?: string }>(
        "_kvdb_schedules",
        {
          autoBatch: false,
          cache: false,
          internal: true,
        },
      );
      let claimedSched: ScheduledJob<Payload> | undefined;
      await scheduleTable
        .update(`${this.name}:${scheduleName}`, (curr) => {
          if (!curr || curr.lastTriggeredJobId === jobId) {
            throw new Error("__KVDB_SCHED_SKIP__");
          }
          claimedSched = curr;
          return { ...curr, lastTriggeredJobId: jobId };
        })
        .catch(() => {
          claimedSched = undefined;
        });
      if (!claimedSched) return;

      const now = Date.now();
      let nextRunAt = 0;
      if (claimedSched.cron) {
        nextRunAt = getNextCronTime(claimedSched.cron, now);
      } else if (claimedSched.everyMs) {
        nextRunAt = now + claimedSched.everyMs;
      }

      if (nextRunAt > 0) {
        const nextJobId = `sched:${this.name}:${scheduleName}:${nextRunAt}`;
        await this.push(claimedSched.payload, {
          ...claimedSched.options,
          jobId: nextJobId,
          delayMs: Math.max(0, nextRunAt - now),
        });
      }
    } catch {
      // Best-effort schedule trigger
    }
  }

  private toJob(record: PhysicalRecord<QueueColumns, JobData<Payload, Result>>): Job<Payload, Result> {
    return {
      id: String(record.key),
      state: (record.columns.state ?? "waiting") as JobState,
      priority: record.columns.priority ?? 0,
      runAt: record.columns.runAt ?? 0,
      attempts: record.columns.attempts ?? 0,
      maxAttempts: record.columns.maxAttempts ?? this.defaultMaxAttempts,
      lockToken: record.columns.lockToken ?? undefined,
      lockExpiresAt: record.columns.lockExpiresAt ?? undefined,
      createdAt: record.columns.createdAt ?? 0,
      updatedAt: record.columns.updatedAt ?? 0,
      payload: record.value.payload,
      result: record.value.result,
      error: record.value.error,
    };
  }
}

const MAX_BACKOFF_DELAY_MS = 24 * 60 * 60 * 1000;

function calculateBackoff(backoff: BackoffOptions, attempts: number): number {
  const base = Number.isFinite(backoff.delayMs) && backoff.delayMs > 0 ? backoff.delayMs : 1000;
  if (backoff.type === "fixed") {
    return Math.min(MAX_BACKOFF_DELAY_MS, base);
  }
  const exp = Math.min(30, Math.max(0, attempts - 1));
  return Math.min(MAX_BACKOFF_DELAY_MS, base * Math.pow(2, exp));
}
