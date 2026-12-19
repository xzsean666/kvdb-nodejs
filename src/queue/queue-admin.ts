// Observability & maintenance helpers for Queue.

import type { Table } from "../core/table.js";
import type { PhysicalRecord } from "../core/table-schema.js";
import type { Job, JobData, JobState, QueueStats } from "./types.js";
import type { QueueColumns } from "./queue.js";

const RETRY_SKIP = Symbol("kvdb.queue.retrySkip");

export interface QueueAdminHost<Payload, Result> {
  readonly table: Table<JobData<Payload, Result>, QueueColumns>;
  toJob(record: PhysicalRecord<QueueColumns, JobData<Payload, Result>>): Job<Payload, Result>;
}

/**
 * Get a job by ID.
 */
export async function getJob<Payload, Result>(
  host: QueueAdminHost<Payload, Result>,
  jobId: string,
): Promise<Job<Payload, Result> | undefined> {
  const record = await host.table.getRecord(jobId);
  return record ? host.toJob(record) : undefined;
}

/**
 * Get queue statistics by state using high-performance native database count aggregation.
 */
export async function getStats<Payload, Result>(
  host: QueueAdminHost<Payload, Result>,
  _options: { limit?: number } = {},
): Promise<QueueStats> {
  const states: JobState[] = ["waiting", "active", "delayed", "completed", "failed"];
  const stats: QueueStats = {
    waiting: 0,
    active: 0,
    delayed: 0,
    completed: 0,
    failed: 0,
    total: 0,
  };

  const grouped = await host.table.countByColumn("state");
  if (grouped) {
    for (const s of states) {
      const c = grouped[s] ?? 0;
      stats[s] = c;
      stats.total += c;
    }
    return stats;
  }

  const counts = await Promise.all(
    states.map((s) => host.table.count({ where: { state: s } })),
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
export async function retryFailed<Payload, Result>(
  host: QueueAdminHost<Payload, Result>,
  jobId?: string,
  options: { limit?: number } = {},
): Promise<number> {
  const now = Date.now();
  const buildRetryReset = (
    currentValue: JobData<Payload, Result>,
    currentColumns: Partial<QueueColumns>,
  ) => ({
    value: { ...currentValue, error: undefined, stack: undefined },
    columns: {
      ...currentColumns,
      state: "waiting" as JobState,
      runAt: now,
      attempts: 0,
      lockToken: null,
      lockExpiresAt: null,
      updatedAt: now,
    },
  });

  const retrySingle = async (id: string): Promise<number> => {
    try {
      await host.table.updateRecord(id, (current) => {
        if (!current || current.columns.state !== "failed") {
          throw RETRY_SKIP;
        }
        return buildRetryReset(current.value, current.columns);
      });
      return 1;
    } catch (err) {
      if (err === RETRY_SKIP) return 0;
      throw err;
    }
  };

  if (jobId) {
    return retrySingle(jobId);
  }

  const limit = options.limit ?? 500;
  const failedRecords = await host.table.findRecords({
    where: { state: "failed" },
    select: ["_id"],
    limit,
  });
  if (failedRecords.length === 0) return 0;

  let retried = 0;
  const BATCH_SIZE = 50;
  for (let i = 0; i < failedRecords.length; i += BATCH_SIZE) {
    const slice = failedRecords.slice(i, i + BATCH_SIZE);
    const outcomes = await Promise.all(slice.map((r) => retrySingle(String(r.key))));
    for (const n of outcomes) retried += n;
  }

  return retried;
}

/**
 * Clean old completed or failed jobs with batch chunking protection.
 */
export async function clean<Payload, Result>(
  host: QueueAdminHost<Payload, Result>,
  options: { olderThanMs?: number; states?: JobState[]; limit?: number } = {},
): Promise<number> {
  const olderThanMs = options.olderThanMs ?? 86_400_000; // default 24h
  const targetStates = options.states ?? ["completed", "failed"];
  const cutoff = Date.now() - olderThanMs;
  const limit = options.limit ?? 1000;

  let totalDeleted = 0;
  while (true) {
    const toClean = await host.table.findRecords({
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
    const deleted = await host.table.deleteMany(toClean.map((r) => r.key));
    totalDeleted += deleted;
    if (deleted === 0 || toClean.length < limit || options.limit !== undefined) {
      break;
    }
  }

  return totalDeleted;
}
