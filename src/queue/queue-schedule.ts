// Cron & interval scheduling helpers for Queue.

import { randomUUID } from "node:crypto";
import type { KVDB } from "../core/kvdb.js";
import type { Table } from "../core/table.js";
import { KvdbConfigError, KvdbQueueError } from "../core/errors.js";
import { getNextCronTime } from "../schedule/cron-parser.js";
import type { CronOrInterval, ScheduledJob, ScheduleOptions } from "../schedule/types.js";
import type { Job, JobData, JobOptions } from "./types.js";
import type { QueueKeys } from "./queue.js";

const SCHED_SKIP = Symbol("kvdb.queue.schedSkip");

export interface StoredSchedule<Payload> extends ScheduledJob<Payload> {
  lastTriggeredJobId?: string;
  scheduleToken?: string;
}

export interface QueueScheduleHost<Payload, Result> {
  readonly name: string;
  readonly encodedQueueName: string;
  readonly db: KVDB;
  readonly table: Table<JobData<Payload, Result>, QueueKeys>;
  scheduleTable?: Table<StoredSchedule<Payload>>;
  validateJobOptions(options: JobOptions): void;
  push(payload: Payload, options?: JobOptions): Promise<Job<Payload, Result>>;
}

export function scheduleKey(encodedQueueName: string, scheduleName: string): string {
  return `${encodedQueueName}::${encodeURIComponent(scheduleName)}`;
}

export function scheduleJobPrefix(encodedQueueName: string, scheduleName: string): string {
  return `sched:${encodedQueueName}::${encodeURIComponent(scheduleName)}:`;
}

async function cancelQueuedScheduleJobs<Payload, Result>(
  host: QueueScheduleHost<Payload, Result>,
  name: string,
  excludeToken?: string,
): Promise<void> {
  const schedPrefix = scheduleJobPrefix(host.encodedQueueName, name);
  const keepPrefix = excludeToken ? `${schedPrefix}${excludeToken}:` : undefined;
  const keysToDelete: Array<string | number> = [];
  for await (const rec of host.table.findRecordsCursor({
    where: { state: { $in: ["delayed", "waiting"] } },
    select: ["_id"],
  })) {
    const keyStr = String(rec.key);
    if (keyStr.startsWith(schedPrefix) && (!keepPrefix || !keyStr.startsWith(keepPrefix))) {
      keysToDelete.push(rec.key);
    }
  }
  const CANCEL_CHUNK_SIZE = 200;
  for (let i = 0; i < keysToDelete.length; i += CANCEL_CHUNK_SIZE) {
    await host.table.deleteMany(keysToDelete.slice(i, i + CANCEL_CHUNK_SIZE));
  }
}

export function getScheduleTable<Payload, Result>(
  host: QueueScheduleHost<Payload, Result>,
): Table<StoredSchedule<Payload>> {
  if (!host.scheduleTable) {
    host.scheduleTable = host.db.table<StoredSchedule<Payload>>("_kvdb_schedules", {
      autoBatch: false,
      cache: false,
      internal: true,
    });
  }
  return host.scheduleTable;
}

/**
 * Register a distributed recurring schedule (standard 5-field Cron or interval).
 * Automatically enqueues the next delayed run into the queue.
 */
export async function schedule<Payload, Result>(
  host: QueueScheduleHost<Payload, Result>,
  name: string,
  cronOrInterval: CronOrInterval,
  payload: Payload,
  options: ScheduleOptions = {},
): Promise<ScheduledJob<Payload>> {
  if (typeof name !== "string" || name.trim().length === 0) {
    throw new KvdbConfigError("Schedule name must be a non-empty string");
  }
  host.validateJobOptions(options);
  const now = Date.now();
  let cron: string | undefined;
  let everyMs: number | undefined;

  if (typeof cronOrInterval === "string") {
    cron = cronOrInterval;
  } else if (cronOrInterval && typeof cronOrInterval === "object") {
    cron = cronOrInterval.cron;
    everyMs = cronOrInterval.everyMs;
  } else {
    throw new KvdbConfigError("Schedule requires a valid cron expression or positive finite everyMs interval");
  }

  if (cron !== undefined && (typeof cron !== "string" || cron.trim().length === 0)) {
    throw new KvdbConfigError("Schedule cron expression must be a non-empty string");
  }
  if (
    everyMs !== undefined &&
    (typeof everyMs !== "number" || !Number.isFinite(everyMs) || everyMs <= 0)
  ) {
    throw new KvdbConfigError(`Schedule everyMs must be a positive finite number, got ${String(everyMs)}`);
  }
  if (!cron && everyMs === undefined) {
    throw new KvdbConfigError("Schedule requires a valid cron expression or positive finite everyMs interval");
  }

  const nextRunAt = cron ? getNextCronTime(cron, now, options.timezone) : now + everyMs!;

  const scheduleToken = randomUUID();
  const scheduledJob: StoredSchedule<Payload> = {
    name,
    queue: host.name,
    cron,
    everyMs,
    payload,
    options,
    nextRunAt,
    createdAt: now,
    scheduleToken,
  };

  const scheduleTable = getScheduleTable(host);
  const schedKey = scheduleKey(host.encodedQueueName, name);
  await scheduleTable.set(schedKey, scheduledJob);

  // Enqueue the delayed job with deterministic token-scoped jobId to prevent duplicates
  // and isolate superseded schedules from firing under a replacement schedule's token.
  // Roll back the schedule metadata if pushing the initial delayed job fails.
  const jobId = `${scheduleJobPrefix(host.encodedQueueName, name)}${scheduleToken}:${nextRunAt}`;
  try {
    await host.push(payload, {
      ...options,
      jobId,
      delayMs: Math.max(0, nextRunAt - now),
    });
  } catch (err) {
    await scheduleTable
      .get(schedKey)
      .then(async (curr) => {
        if (curr && curr.scheduleToken === scheduleToken) {
          await scheduleTable.delete(schedKey);
        }
      })
      .catch(() => {});
    throw err;
  }

  // Cancel any stale delayed/waiting occurrences left by a previous schedule with the same name.
  await cancelQueuedScheduleJobs(host, name, scheduleToken).catch(() => {});

  return {
    name,
    queue: host.name,
    cron,
    everyMs,
    payload,
    options,
    nextRunAt,
    createdAt: now,
  };
}

/**
 * Remove a recurring schedule.
 */
export async function unschedule<Payload, Result>(
  host: QueueScheduleHost<Payload, Result>,
  name: string,
): Promise<boolean> {
  const scheduleTable = getScheduleTable(host);
  const deleted = await scheduleTable.delete(scheduleKey(host.encodedQueueName, name));
  try {
    await cancelQueuedScheduleJobs(host, name);
  } catch (err) {
    throw new KvdbQueueError(`Failed to cancel queued occurrences for schedule "${name}"`, { cause: err });
  }
  return deleted;
}

/**
 * List all registered schedules for this queue.
 */
export async function listScheduled<Payload, Result>(
  host: QueueScheduleHost<Payload, Result>,
): Promise<ScheduledJob<Payload>[]> {
  const scheduleTable = getScheduleTable(host);
  const records = await scheduleTable.getByPrefix(`${host.encodedQueueName}::`);
  return records
    .filter((r) => r.value && r.value.queue === host.name)
    .map((r) => {
      const { lastTriggeredJobId: _last, scheduleToken: _tok, ...publicSched } = r.value;
      return publicSched;
    });
}

/**
 * Proactively enqueue the next occurrence of a recurring schedule when a job is claimed or dead-lettered.
 */
export async function triggerNextSchedule<Payload, Result>(
  host: QueueScheduleHost<Payload, Result>,
  jobId: string,
): Promise<void> {
  const queuePrefix = `sched:${host.encodedQueueName}::`;
  if (!jobId.startsWith(queuePrefix)) return;
  const remainder = jobId.slice(queuePrefix.length);
  const lastColon = remainder.lastIndexOf(":");
  if (lastColon <= 0) return;
  const prevColon = remainder.lastIndexOf(":", lastColon - 1);
  if (prevColon <= 0) return;
  const jobScheduleToken = remainder.slice(prevColon + 1, lastColon);
  if (!jobScheduleToken) return;
  let scheduleName: string;
  try {
    scheduleName = decodeURIComponent(remainder.slice(0, prevColon));
  } catch {
    return;
  }
  if (!scheduleName) return;

  const schedKey = scheduleKey(host.encodedQueueName, scheduleName);
  const scheduleTable = getScheduleTable(host);
  let claimedSched: StoredSchedule<Payload> | undefined;
  let previousLastTriggeredJobId: string | undefined;
  try {
    await scheduleTable.update(schedKey, (curr) => {
      if (!curr || curr.scheduleToken !== jobScheduleToken || curr.lastTriggeredJobId === jobId) {
        throw SCHED_SKIP;
      }
      claimedSched = curr;
      previousLastTriggeredJobId = curr.lastTriggeredJobId;
      return { ...curr, lastTriggeredJobId: jobId };
    });
  } catch (err) {
    if (err === SCHED_SKIP) return;
    // Keep pop() resilient if the schedule table itself is temporarily unavailable.
    return;
  }
  if (!claimedSched) return;

  try {
    const now = Date.now();
    let nextRunAt = 0;
    if (claimedSched.cron) {
      nextRunAt = getNextCronTime(claimedSched.cron, now, claimedSched.options?.timezone);
    } else if (
      typeof claimedSched.everyMs === "number" &&
      Number.isFinite(claimedSched.everyMs) &&
      claimedSched.everyMs > 0
    ) {
      nextRunAt = now + claimedSched.everyMs;
    }

    if (nextRunAt > 0) {
      // Guard against resurrection if unschedule() or a replacement schedule() ran concurrently
      const stillActive = await scheduleTable.get(schedKey);
      if (!stillActive || stillActive.scheduleToken !== jobScheduleToken) {
        return;
      }
      const nextJobId = `${scheduleJobPrefix(host.encodedQueueName, scheduleName)}${jobScheduleToken}:${nextRunAt}`;
      await host.push(claimedSched.payload, {
        ...claimedSched.options,
        jobId: nextJobId,
        delayMs: Math.max(0, nextRunAt - now),
      });
    }
  } catch (err) {
    // Revert lastTriggeredJobId so a transient failure does not permanently kill the schedule
    await scheduleTable
      .update(schedKey, (curr) => {
        if (
          !curr ||
          curr.scheduleToken !== claimedSched!.scheduleToken ||
          curr.lastTriggeredJobId !== jobId
        ) {
          throw SCHED_SKIP;
        }
        return { ...curr, lastTriggeredJobId: previousLastTriggeredJobId };
      })
      .catch(() => {});
    throw err;
  }
}
