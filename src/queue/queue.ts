// Queue — persistent, zero-dependency, crash-resilient task queue (docs/AI/tasks/TASK-028-QUEUE.md).

import { randomUUID } from "node:crypto";
import type { KVDB } from "../core/kvdb.js";
import type { Table } from "../core/table.js";
import type { TableSchema, PhysicalRecord } from "../core/table-schema.js";
import { KvdbQueueError, KvdbConfigError } from "../core/errors.js";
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
import * as queueSchedule from "./queue-schedule.js";
import * as queueAdmin from "./queue-admin.js";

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

function validateJobOptions(options: JobOptions): void {
  if (
    options.delayMs !== undefined &&
    (typeof options.delayMs !== "number" || !Number.isFinite(options.delayMs) || options.delayMs < 0)
  ) {
    throw new KvdbConfigError(`Job delayMs must be a non-negative finite number, got ${options.delayMs}`);
  }
  if (
    options.priority !== undefined &&
    (typeof options.priority !== "number" || !Number.isFinite(options.priority))
  ) {
    throw new KvdbConfigError(`Job priority must be a finite number, got ${options.priority}`);
  }
  if (
    options.maxAttempts !== undefined &&
    (!Number.isSafeInteger(options.maxAttempts) || options.maxAttempts < 1)
  ) {
    throw new KvdbConfigError(`Job maxAttempts must be a safe integer >= 1, got ${options.maxAttempts}`);
  }
}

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
  private readonly encodedQueueName: string;
  private readonly host: queueSchedule.QueueScheduleHost<Payload, Result> &
    queueAdmin.QueueAdminHost<Payload, Result>;

  constructor(
    readonly name: string,
    private readonly db: KVDB,
    options: QueueOptions = {},
  ) {
    if (typeof name !== "string" || name.trim().length === 0) {
      throw new KvdbConfigError("Queue name must be a non-empty string");
    }
    const visibility = options.defaultVisibilityTimeoutMs ?? 30_000;
    if (typeof visibility !== "number" || !Number.isFinite(visibility) || visibility <= 0) {
      throw new KvdbConfigError(
        `Queue defaultVisibilityTimeoutMs must be a positive finite number, got ${visibility}`,
      );
    }
    const maxAttempts = options.defaultMaxAttempts ?? 3;
    if (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1) {
      throw new KvdbConfigError(
        `Queue defaultMaxAttempts must be a safe integer >= 1, got ${maxAttempts}`,
      );
    }
    this.defaultVisibilityTimeoutMs = visibility;
    this.defaultMaxAttempts = maxAttempts;
    this.defaultBackoff = options.defaultBackoff ?? { type: "exponential", delayMs: 1000 };
    this.encodedQueueName = encodeURIComponent(name);

    this.table = this.db.table<JobData<Payload, Result>, QueueColumns>(
      `_kvdb_queue_${name}`,
      {
        schema: QUEUE_TABLE_SCHEMA,
        autoBatch: false, // Strict transactional isolation for lease polling
        cache: false,
        internal: true,
      },
    );

    this.host = {
      name: this.name,
      encodedQueueName: this.encodedQueueName,
      db: this.db,
      table: this.table,
      validateJobOptions,
      push: (payload, opts) => this.push(payload, opts),
      toJob: (record) => this.toJob(record),
    };
  }

  /**
   * Push a job into the queue.
   */
  async push(payload: Payload, options: JobOptions = {}): Promise<Job<Payload, Result>> {
    validateJobOptions(options);
    const id = options.jobId ?? randomUUID();
    const { data, columns, job } = this.buildJobRecord(id, payload, options, Date.now());

    if (options.jobId !== undefined) {
      const existing = await this.upsertExplicitJob(id, data, columns);
      if (existing) return existing;
    } else {
      await this.table.set(id, data, { keys: columns });
    }

    return job;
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
      validateJobOptions(opts);
      return { item, opts, id: opts.jobId ?? randomUUID(), explicitId: opts.jobId !== undefined };
    });

    const toWrite: Array<{ key: string; value: JobData<Payload, Result>; keys: QueueColumns }> = [];
    const results: Job<Payload, Result>[] = new Array(candidates.length);
    const explicitBatchResults = new Map<string, Job<Payload, Result>>();

    for (let idx = 0; idx < candidates.length; idx++) {
      const { item, opts, id, explicitId } = candidates[idx]!;
      if (explicitId) {
        const dupInBatch = explicitBatchResults.get(id);
        if (dupInBatch) {
          results[idx] = dupInBatch;
          continue;
        }
      }
      const { data, columns, job } = this.buildJobRecord(id, item.payload, opts, now);
      if (explicitId) {
        const finalJob = (await this.upsertExplicitJob(id, data, columns)) ?? job;
        explicitBatchResults.set(id, finalJob);
        results[idx] = finalJob;
      } else {
        toWrite.push({ key: id, value: data, keys: columns });
        results[idx] = job;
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
          if (!current) throw JOB_NOT_FOUND;
          const updateNow = Date.now();
          const rec = current.columns;
          const isExpiredLease =
            rec.state === "active" && typeof rec.lockExpiresAt === "number" && rec.lockExpiresAt <= updateNow;
          if (rec.state !== "waiting" && rec.state !== "delayed" && !isExpiredLease) {
            throw JOB_ALREADY_CLAIMED;
          }

          const currentAttempts = rec.attempts ?? 0;
          const maxAttempts = rec.maxAttempts ?? this.defaultMaxAttempts;
          if (isExpiredLease && currentAttempts >= maxAttempts) {
            deadLettered = true;
            return {
              value: { ...current.value, error: "Job exceeded maxAttempts after lease expiration" },
              columns: { state: "failed", lockToken: null, lockExpiresAt: null, updatedAt: updateNow },
            };
          }

          return {
            value: current.value,
            columns: {
              state: "active",
              lockToken,
              lockExpiresAt: updateNow + visibilityMs,
              attempts: currentAttempts + 1,
              updatedAt: updateNow,
            },
          };
        });

        // Proactively schedule next recurring occurrence on claim or dead-letter
        await queueSchedule.triggerNextSchedule(this.host, jobId);
        if (deadLettered) continue;

        return this.toJob({ key: jobId, value: updated.value, columns: updated.columns });
      } catch (err) {
        if (err === JOB_NOT_FOUND || err === JOB_ALREADY_CLAIMED) continue;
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
    const ackToken = randomUUID();
    const driver = await this.table.getDriver();

    const applyAck = async (): Promise<{ found: boolean; shouldDelete: boolean }> => {
      let shouldDelete = false;
      try {
        await this.table.updateRecord(jobId, (current) => {
          if (!current) throw JOB_NOT_FOUND;
          if (current.columns.lockToken !== lockToken) {
            throw new KvdbQueueError(`Cannot ack job "${jobId}": lock token mismatch or lease expired`);
          }
          shouldDelete = Boolean(current.value.removeOnComplete);
          const nextValue: JobData<Payload, Result> & { _ackToken?: string } = {
            ...current.value,
            result,
            error: undefined,
            stack: undefined,
            ...(shouldDelete ? { _ackToken: ackToken } : {}),
          };
          return {
            value: nextValue,
            columns: { state: "completed", lockToken: null, lockExpiresAt: null, updatedAt: now },
          };
        });
        return { found: true, shouldDelete };
      } catch (err) {
        if (err === JOB_NOT_FOUND) return { found: false, shouldDelete: false };
        throw err;
      }
    };

    if (driver.transaction) {
      return this.db.transaction(async () => {
        const { found, shouldDelete } = await applyAck();
        if (!found) return false;
        return shouldDelete ? this.table.delete(jobId) : true;
      });
    }

    const { found, shouldDelete } = await applyAck();
    if (!found) return false;

    if (shouldDelete) {
      // Re-verify ownership before deleting so a concurrently re-pushed jobId is never removed
      const latest = await this.table.getRecord(jobId);
      if (
        !latest ||
        latest.columns.state !== "completed" ||
        (latest.value as JobData<Payload, Result> & { _ackToken?: string })._ackToken !== ackToken
      ) {
        return true;
      }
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
    let willRetry = false;
    try {
      await this.table.updateRecord(jobId, (current) => {
        if (!current) throw JOB_NOT_FOUND;
        if (current.columns.lockToken !== lockToken) {
          throw new KvdbQueueError(`Cannot nack job "${jobId}": lock token mismatch or lease expired`);
        }

        const attempts = current.columns.attempts ?? 1;
        const maxAttempts = current.columns.maxAttempts ?? this.defaultMaxAttempts;
        const value = { ...current.value, error: errMessage, stack: errStack };

        if (attempts >= maxAttempts) {
          willRetry = false;
          return {
            value,
            columns: { state: "failed", lockToken: null, lockExpiresAt: null, updatedAt: now },
          };
        }

        willRetry = true;
        const delay = calculateBackoff(current.value.backoff ?? this.defaultBackoff, attempts);
        return {
          value,
          columns: { state: "delayed", runAt: now + delay, lockToken: null, lockExpiresAt: null, updatedAt: now },
        };
      });
      return willRetry;
    } catch (err) {
      if (err === JOB_NOT_FOUND) return false;
      throw err;
    }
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
          columns: { lockExpiresAt: now + duration, updatedAt: now },
        };
      });
      return true;
    } catch (err) {
      if (err === HEARTBEAT_INVALID) return false;
      throw err;
    }
  }

  /** Get a job by ID. */
  getJob(jobId: string): Promise<Job<Payload, Result> | undefined> {
    return queueAdmin.getJob(this.host, jobId);
  }

  /** Get queue statistics by state using high-performance native database count aggregation. */
  getStats(options: { limit?: number } = {}): Promise<QueueStats> {
    return queueAdmin.getStats(this.host, options);
  }

  /** Re-queue failed jobs back to waiting. */
  retryFailed(jobId?: string, options: { limit?: number } = {}): Promise<number> {
    return queueAdmin.retryFailed(this.host, jobId, options);
  }

  /** Clean old completed or failed jobs with batch chunking protection. */
  clean(options: { olderThanMs?: number; states?: JobState[]; limit?: number } = {}): Promise<number> {
    return queueAdmin.clean(this.host, options);
  }

  /** Register a distributed recurring schedule (standard 5-field Cron or interval). */
  schedule(
    name: string,
    cronOrInterval: CronOrInterval,
    payload: Payload,
    options: ScheduleOptions = {},
  ): Promise<ScheduledJob<Payload>> {
    return queueSchedule.schedule(this.host, name, cronOrInterval, payload, options);
  }

  /** Remove a recurring schedule. */
  unschedule(name: string): Promise<boolean> {
    return queueSchedule.unschedule(this.host, name);
  }

  /** List all registered schedules for this queue. */
  listScheduled(): Promise<ScheduledJob<Payload>[]> {
    return queueSchedule.listScheduled(this.host);
  }

  private buildJobRecord(
    id: string,
    payload: Payload,
    options: JobOptions,
    now: number,
  ): { data: JobData<Payload, Result>; columns: QueueColumns; job: Job<Payload, Result> } {
    const delayMs = options.delayMs ?? 0;
    const base = {
      state: (delayMs > 0 ? "delayed" : "waiting") as JobState,
      priority: options.priority ?? 0,
      runAt: now + delayMs,
      attempts: 0,
      maxAttempts: options.maxAttempts ?? this.defaultMaxAttempts,
      createdAt: now,
      updatedAt: now,
    };
    const data: JobData<Payload, Result> = {
      id,
      payload,
      backoff: options.backoff ?? this.defaultBackoff,
      removeOnComplete: options.removeOnComplete,
    };
    const columns: QueueColumns = { ...base, lockToken: null, lockExpiresAt: null };
    const job: Job<Payload, Result> = { id, ...base, payload };
    return { data, columns, job };
  }

  private async upsertExplicitJob(
    id: string,
    data: JobData<Payload, Result>,
    columns: QueueColumns,
  ): Promise<Job<Payload, Result> | undefined> {
    let existingJob: Job<Payload, Result> | undefined;
    await this.table.updateRecord(id, (current) => {
      if (
        current &&
        (current.columns.state === "waiting" ||
          current.columns.state === "delayed" ||
          current.columns.state === "active")
      ) {
        existingJob = this.toJob({ key: id, value: current.value, columns: current.columns });
        return { value: current.value, columns: current.columns };
      }
      return { value: data, columns };
    });
    return existingJob;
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
