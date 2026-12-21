// Worker — concurrent job runner with visibility timeout leases, auto-heartbeat,
// backoff retries, and graceful shutdown (docs/AI/tasks/completed/TASK-028-QUEUE.md).

import { EventEmitter } from "node:events";
import { KvdbQueueError } from "../core/errors.js";
import type { Queue } from "./queue.js";
import type {
  Job,
  JobProcessor,
  WorkerOptions,
} from "./types.js";

export interface WorkerEvents<Payload = unknown, Result = unknown> {
  completed: (job: Job<Payload, Result>, result: Result) => void;
  failed: (job: Job<Payload, Result>, error: Error) => void;
  error: (error: Error) => void;
  leaseLost: (job: Job<Payload, Result>) => void;
  drained: () => void;
  paused: () => void;
  resumed: () => void;
  closed: () => void;
}

export class Worker<Payload = unknown, Result = unknown> extends EventEmitter {
  readonly concurrency: number;
  readonly pollIntervalMs: number;
  readonly visibilityTimeoutMs: number;
  readonly autoHeartbeat: boolean;
  readonly shutdownTimeoutMs: number;

  private isRunning = false;
  private isPaused = false;
  private isClosed = false;
  private hadWork = false;
  private activeJobs = new Map<
    string,
    {
      job: Job<Payload, Result>;
      controller: AbortController;
      heartbeatTimer?: NodeJS.Timeout;
      timedOut?: boolean;
    }
  >();
  private activePromises = new Set<Promise<void>>();
  private dispatchPromise?: Promise<void>;
  private closePromise?: Promise<void>;
  private pollTimeout?: NodeJS.Timeout;
  private pollResolve?: () => void;

  constructor(
    readonly queue: Queue<Payload, Result>,
    private readonly processor: JobProcessor<Payload, Result>,
    options: WorkerOptions = {},
  ) {
    super();
    const rawConcurrency = options.concurrency ?? 1;
    this.concurrency =
      typeof rawConcurrency === "number" && Number.isFinite(rawConcurrency)
        ? Math.max(1, Math.floor(rawConcurrency))
        : 1;
    const rawPollInterval = options.pollIntervalMs ?? 1000;
    this.pollIntervalMs =
      typeof rawPollInterval === "number" && Number.isFinite(rawPollInterval)
        ? Math.max(50, Math.floor(rawPollInterval))
        : 1000;
    const rawVisibility = options.visibilityTimeoutMs ?? 30_000;
    this.visibilityTimeoutMs =
      typeof rawVisibility === "number" && Number.isFinite(rawVisibility)
        ? Math.max(1000, Math.floor(rawVisibility))
        : 30_000;
    this.autoHeartbeat = options.autoHeartbeat ?? true;
    const rawShutdownTimeout = options.shutdownTimeoutMs ?? 30_000;
    this.shutdownTimeoutMs =
      typeof rawShutdownTimeout === "number" && Number.isFinite(rawShutdownTimeout)
        ? Math.max(0, Math.floor(rawShutdownTimeout))
        : 30_000;
  }

  get running(): boolean {
    return this.isRunning;
  }

  get paused(): boolean {
    return this.isPaused;
  }

  get active(): number {
    return this.activeJobs.size;
  }

  /**
   * Start the worker and begin polling for ready jobs.
   */
  start(): this {
    if (this.isClosed) {
      throw new KvdbQueueError("Worker has been closed and cannot be restarted");
    }
    if (this.isRunning) return this;
    this.isRunning = true;
    this.isPaused = false;
    this.dispatchPromise = this.dispatchLoop();
    return this;
  }

  /**
   * Pause polling for new jobs. In-flight jobs will continue until completion.
   */
  pause(): void {
    if (this.isPaused) return;
    this.isPaused = true;
    this.emit("paused");
  }

  /**
   * Resume polling for jobs.
   */
  resume(): void {
    if (!this.isPaused) return;
    this.isPaused = false;
    this.emit("resumed");
    this.wakeUp();
  }

  /**
   * Graceful shutdown: stop polling, clear timers, and await all active in-flight jobs.
   */
  async close(): Promise<void> {
    if (this.closePromise) {
      return this.closePromise;
    }
    if (this.isClosed) return;
    const wasRunning = this.isRunning;
    this.isClosed = true;
    this.isRunning = false;
    this.isPaused = false;

    if (!wasRunning) {
      this.emit("closed");
      return;
    }

    this.closePromise = (async () => {
      // Wake up any sleeping poll loop
      this.wakeUp();

      // Await dispatch loop to exit
      if (this.dispatchPromise) {
        await this.dispatchPromise.catch(() => {});
        this.dispatchPromise = undefined;
      }

      // Await all in-flight jobs up to shutdownTimeoutMs
      if (this.activePromises.size > 0) {
        const allJobs = Promise.allSettled(Array.from(this.activePromises));
        let shutdownTimer: NodeJS.Timeout | undefined;
        let timedOut = false;
        const timeoutPromise = new Promise<void>((resolve) => {
          shutdownTimer = setTimeout(() => {
            timedOut = true;
            resolve();
          }, this.shutdownTimeoutMs);
          shutdownTimer.unref?.();
        });
        await Promise.race([allJobs, timeoutPromise]);
        if (shutdownTimer) {
          clearTimeout(shutdownTimer);
        }
        if (timedOut && this.activePromises.size > 0) {
          const remaining = this.activePromises.size;
          const abortReason = new Error(`Worker shutdown timed out after ${this.shutdownTimeoutMs}ms`);
          for (const entry of this.activeJobs.values()) {
            entry.timedOut = true;
            entry.controller.abort(abortReason);
          }
          this.emitErrorSafe(
            new Error(
              `Worker shutdown timed out after ${this.shutdownTimeoutMs}ms with ${remaining} active job(s) still running`,
            ),
          );
        }
      }

      // Clean up any remaining heartbeat timers
      for (const entry of this.activeJobs.values()) {
        if (entry.heartbeatTimer) {
          clearInterval(entry.heartbeatTimer);
          entry.heartbeatTimer = undefined;
        }
      }
      this.activeJobs.clear();

      this.emit("closed");
    })().finally(() => {
      this.closePromise = undefined;
    });

    return this.closePromise;
  }

  private wakeUp(): void {
    if (this.pollTimeout) {
      clearTimeout(this.pollTimeout);
      this.pollTimeout = undefined;
    }
    if (this.pollResolve) {
      const resolve = this.pollResolve;
      this.pollResolve = undefined;
      resolve();
    }
  }

  private sleep(ms: number): Promise<void> {
    const safeMs =
      typeof ms === "number" && Number.isFinite(ms) && ms > 0 ? ms : this.pollIntervalMs;
    return new Promise<void>((resolve) => {
      this.pollResolve = resolve;
      this.pollTimeout = setTimeout(() => {
        this.pollTimeout = undefined;
        this.pollResolve = undefined;
        resolve();
      }, safeMs);
      this.pollTimeout.unref?.();
    });
  }

  private async dispatchLoop(): Promise<void> {
    if (this.closePromise) {
      await this.closePromise.catch(() => {});
    }
    while (this.isRunning) {
      if (this.isPaused) {
        await this.sleep(this.pollIntervalMs);
        continue;
      }

      // Check available capacity
      const availableSlots = this.concurrency - this.activeJobs.size;
      if (availableSlots <= 0) {
        // All worker slots are busy; sleep until spawnJob().finally() calls wakeUp()
        await this.sleep(this.pollIntervalMs);
        continue;
      }

      let poppedAny = false;
      let popErrored = false;

      // Fill available slots
      for (let i = 0; i < availableSlots; i++) {
        if (!this.isRunning || this.isPaused) break;

        let job: Job<Payload, Result> | undefined;
        try {
          job = await this.queue.pop({ visibilityTimeoutMs: this.visibilityTimeoutMs });
        } catch (err) {
          popErrored = true;
          if (this.isRunning && this.listenerCount("error") > 0) {
            this.emit("error", err instanceof Error ? err : new Error(String(err)));
          }
          break;
        }

        if (!job) {
          // No ready job at this moment
          break;
        }

        if (!this.isRunning) {
          if (job.lockToken) {
            await this.queue.releaseLease(job.id, job.lockToken).catch(() => {});
          }
          break;
        }

        poppedAny = true;
        this.hadWork = true;
        this.spawnJob(job);
      }

      if (!poppedAny && !popErrored && this.activeJobs.size === 0 && this.hadWork) {
        this.hadWork = false;
        this.emit("drained");
      }

      if (!poppedAny) {
        // Nothing was ready to pop, back off for pollIntervalMs
        await this.sleep(this.pollIntervalMs);
      }
    }
  }

  private emitErrorSafe(err: unknown): void {
    if (this.listenerCount("error") > 0) {
      this.emit("error", err instanceof Error ? err : new Error(String(err)));
    }
  }

  private spawnJob(job: Job<Payload, Result>): void {
    const execKey = `${job.id}:${job.lockToken ?? ""}`;
    const controller = new AbortController();
    const jobEntry: {
      job: Job<Payload, Result>;
      controller: AbortController;
      heartbeatTimer?: NodeJS.Timeout;
      timedOut?: boolean;
    } = { job, controller };

    if (this.autoHeartbeat && job.lockToken) {
      const interval = Math.max(250, Math.floor(this.visibilityTimeoutMs / 3));
      let heartbeatInFlight = false;
      let consecutiveFailures = 0;
      let lastHeartbeatOkAt = Date.now();
      jobEntry.heartbeatTimer = setInterval(() => {
        if (heartbeatInFlight || !jobEntry.heartbeatTimer) return;
        heartbeatInFlight = true;
        void this.queue
          .heartbeat(job.id, job.lockToken!, this.visibilityTimeoutMs)
          .then((ok) => {
            consecutiveFailures = 0;
            if (ok) {
              lastHeartbeatOkAt = Date.now();
            } else {
              if (jobEntry.heartbeatTimer) {
                clearInterval(jobEntry.heartbeatTimer);
                jobEntry.heartbeatTimer = undefined;
              }
              jobEntry.controller.abort(new Error(`Lease lost for job "${job.id}"`));
              this.emit("leaseLost", job);
            }
          })
          .catch((hbErr) => {
            consecutiveFailures++;
            if (consecutiveFailures >= 2 && this.isRunning) {
              this.emitErrorSafe(hbErr);
            }
            if (Date.now() - lastHeartbeatOkAt >= this.visibilityTimeoutMs) {
              if (jobEntry.heartbeatTimer) {
                clearInterval(jobEntry.heartbeatTimer);
                jobEntry.heartbeatTimer = undefined;
              }
              jobEntry.controller.abort(
                new Error(`Lease expired for job "${job.id}" after repeated heartbeat failures`),
              );
              this.emit("leaseLost", job);
            }
          })
          .finally(() => {
            heartbeatInFlight = false;
          });
      }, interval);
      jobEntry.heartbeatTimer.unref?.();
    }

    this.activeJobs.set(execKey, jobEntry);

    let promise!: Promise<void>;
    promise = (async () => {
      try {
        let result!: Result;
        let processed = false;
        try {
          result = await this.processor(job, controller.signal);
          processed = true;
        } catch (err) {
          if (jobEntry.heartbeatTimer) {
            clearInterval(jobEntry.heartbeatTimer);
            jobEntry.heartbeatTimer = undefined;
          }
          if (jobEntry.timedOut) return;
          const errorObj = err instanceof Error ? err : new Error(String(err));
          try {
            if (job.lockToken) {
              await this.queue.nack(job.id, job.lockToken, errorObj);
            }
          } catch (nackErr) {
            if (this.isRunning && this.listenerCount("error") > 0) {
              this.emit("error", nackErr instanceof Error ? nackErr : new Error(String(nackErr)));
            }
          }
          this.emit("failed", job, errorObj);
        }

        if (processed) {
          if (jobEntry.heartbeatTimer) {
            clearInterval(jobEntry.heartbeatTimer);
            jobEntry.heartbeatTimer = undefined;
          }
          if (jobEntry.timedOut) return;
          try {
            if (job.lockToken) {
              await this.queue.ack(job.id, job.lockToken, result);
            }
            this.emit("completed", job, result);
          } catch (ackErr) {
            if (this.isRunning && this.listenerCount("error") > 0) {
              this.emit("error", ackErr instanceof Error ? ackErr : new Error(String(ackErr)));
            }
          }
        }
      } finally {
        this.activeJobs.delete(execKey);
        this.activePromises.delete(promise);
        // Wake up dispatch loop to immediately pull next job for the freed slot
        this.wakeUp();
      }
    })();

    this.activePromises.add(promise);
  }
}
