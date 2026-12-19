// WriteBatcher — in-memory micro-batch write & coalescing engine (docs/AI/tasks/completed/TASK-029-AUTO-BATCH.md).
//
// Automatically aggregates discrete set(), update(), and delete() operations within
// a configurable debounce window (default 20ms) or capacity threshold (default 50 items).
// Supports Multi-Key secondary indices, two-layer coalescing (in-memory folding vs sequential,
// and SQL multi-row aggregation vs single-statement execution), deterministic primary key sorting
// for PostgreSQL deadlock prevention, managed flush timer, and zero error swallowing.

export interface AutoBatchOptions {
  /**
   * Maximum number of write items to accumulate before triggering an immediate flush.
   * Default: 50.
   */
  maxBatchSize?: number;

  /**
   * Maximum milliseconds to wait before flushing accumulated writes if maxBatchSize is not reached.
   * Default: 20.
   */
  maxWaitMs?: number;

  /**
   * Whether to fold and coalesce writes for the same key in memory.
   * - true (default): set-set overwrite, set-delete cancellation, incremental multi-key merge.
   * - false: strictly sequential FIFO micro-batching without in-memory folding (for CDC/triggers).
   */
  coalesce?: boolean;

  /**
   * Whether to aggregate into a single multi-row SQL statement at the driver layer.
   * - true (default): single INSERT INTO ... VALUES (...), (...) ON CONFLICT statement.
   * - false: execute individual prepared statements within a single transaction.
   */
  sqlAggregation?: boolean;

  /**
   * Maximum in-memory queue capacity before applying synchronous backpressure (force flush).
   * Default: maxBatchSize * 10 (e.g. 500).
   */
  maxBufferSize?: number;

  /**
   * Adaptive low-latency micro-batching: when idle (no active flush in progress),
   * schedules flush on the next microtask (~0ms) so single/sparse writes avoid the
   * 20ms timer delay while synchronous bursts in the same turn still coalesce.
   * Under sustained concurrent flushing, falls back to the normal batch window.
   * Default: true (best of both worlds: ~0ms idle latency + full coalescing under load).
   */
  adaptive?: boolean;
}

export const DEFAULT_AUTOBATCH_OPTIONS: Required<AutoBatchOptions> = {
  maxBatchSize: 50,
  maxWaitMs: 20,
  coalesce: true,
  sqlAggregation: true,
  maxBufferSize: 500,
  adaptive: true,
};

/**
 * Resolves the effective autoBatch options.
 * Defaults to ON (`DEFAULT_AUTOBATCH_OPTIONS`) for high-throughput coalesced writes.
 * Pass `autoBatch: false` on the DB or per-table for immediate durable writes.
 */
export function resolveAutoBatchOptions(
  options?: boolean | AutoBatchOptions,
  parentOptions?: boolean | AutoBatchOptions,
): AutoBatchOptions | undefined {
  if (options === false) return undefined;
  if (options === undefined && parentOptions === false) return undefined;

  const parent = typeof parentOptions === "object" ? parentOptions : {};
  const local = typeof options === "object" ? options : {};

  return {
    ...DEFAULT_AUTOBATCH_OPTIONS,
    ...parent,
    ...local,
  };
}

export type BatchOpType = "set" | "delete";

export interface BatchSetItem<V = unknown> {
  key: string | number;
  value: V;
  keys?: Record<string, unknown>;
  autoSyncKeys?: boolean;
  ttlMs?: number;
  enqueuedAt?: number;
  skipCache?: boolean;
  /** Optional pre-serialized payload to avoid double serialization on flush. */
  encodedValue?: string;
  /** Optional pre-validated schema column map to avoid double validation on flush. */
  validatedColumns?: Record<string, unknown>;
}

export interface BatchOpItem<V = unknown> {
  type: BatchOpType;
  key: string | number;
  item?: BatchSetItem<V>;
}

export interface PendingBatchItem<V = unknown> {
  key: string | number;
  type: BatchOpType;
  item?: BatchSetItem<V>;
  hadPriorSetInSameWindow?: boolean;
  resolves: Array<(val?: boolean) => void>;
  rejects: Array<(err: unknown) => void>;
}

export interface BatchFlushPayload<V = unknown> {
  sets: readonly BatchSetItem<V>[];
  deletes: readonly (string | number)[];
  operations: readonly BatchOpItem<V>[];
  sqlAggregation: boolean;
}

export interface BatchFlushResult {
  /**
   * Set of keys that actually existed and were deleted in the database.
   */
  deletedKeys?: Set<string | number>;
  /**
   * Per-operation deleted indices (used in sequential `coalesce: false` mode).
   */
  deletedOpIndices?: Set<number>;
}

export type FlushHandler<V = unknown> = (
  payload: BatchFlushPayload<V>,
) => Promise<BatchFlushResult | void>;

/**
 * Compare two keys deterministically to guarantee monotonic row-lock acquisition order,
 * completely eliminating deadlock hazards in PostgreSQL concurrent multi-row UPSERTs.
 */
export function compareKeysDeterministic(a: string | number, b: string | number): number {
  if (typeof a === "number" && typeof b === "number") {
    return a - b;
  }
  const strA = String(a);
  const strB = String(b);
  return strA < strB ? -1 : strA > strB ? 1 : 0;
}

/**
 * Filter out dangerous prototype pollution keys (__proto__, constructor, prototype).
 */
export function sanitizeSecondaryKeys(
  keys: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (!keys || typeof keys !== "object") return undefined;
  const clean: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(keys)) {
    const lower = k.toLowerCase();
    if (lower === "__proto__" || lower === "constructor" || lower === "prototype") {
      continue;
    }
    clean[k] = v;
  }
  return clean;
}

export class WriteBatcher<V = unknown> {
  private readonly maxBatchSize: number;
  private readonly maxWaitMs: number;
  private readonly coalesceEnabled: boolean;
  private readonly sqlAggregation: boolean;
  readonly maxBufferSize: number;
  private readonly adaptive: boolean;

  /** Keyed map used when coalesce=true */
  private pendingMap = new Map<string, PendingBatchItem<V>>();
  /** FIFO list used when coalesce=false */
  private pendingList: PendingBatchItem<V>[] = [];

  /** Currently in-flight snapshot being written to storage (for 0-RTT point lookup) */
  private inFlightSnapshot: Map<string, PendingBatchItem<V>> | null = null;

  /** Sequence tracking for barrier guarantees */
  private currentSeq = 0;
  private completedSeq = 0;

  private timer: NodeJS.Timeout | null = null;
  private microtaskScheduled = false;
  private activeFlushPromise?: Promise<void>;

  constructor(
    private readonly flushHandler: FlushHandler<V>,
    options?: AutoBatchOptions,
  ) {
    this.maxBatchSize = Math.max(1, options?.maxBatchSize ?? 50);
    this.maxWaitMs = Math.max(1, options?.maxWaitMs ?? 20);
    this.coalesceEnabled = options?.coalesce ?? true;
    this.sqlAggregation = options?.sqlAggregation ?? true;
    this.maxBufferSize = Math.max(this.maxBatchSize, options?.maxBufferSize ?? this.maxBatchSize * 10);
    this.adaptive = options?.adaptive ?? false;
  }

  /**
   * Enqueues or merges a write item into the micro-batch buffer.
   */
  async enqueue(item: BatchSetItem<V>): Promise<void> {
    // Capacity backpressure check: if buffer is flooded, force immediate drain
    while (this.pendingCount >= this.maxBufferSize) {
      await this.flush();
    }

    this.currentSeq++;

    return new Promise<void>((resolve, reject) => {
      const sanitizedKeys = sanitizeSecondaryKeys(item.keys);
      const cleanItem: BatchSetItem<V> = {
        ...item,
        keys: sanitizedKeys,
        enqueuedAt: item.enqueuedAt ?? Date.now(),
      };

      if (this.coalesceEnabled) {
        const strKey = String(cleanItem.key);
        const existing = this.pendingMap.get(strKey);
        if (existing) {
          if (existing.type === "delete") {
            // Prior delete in the same window is superseded by this set; resolve prior handlers
            // only once this batch actually commits (and propagate errors if flush fails).
            const priorResolves = existing.resolves;
            const priorHadSet = Boolean(existing.hadPriorSetInSameWindow);
            existing.type = "set";
            existing.hadPriorSetInSameWindow = false;
            existing.item = cleanItem;
            existing.resolves = [
              ...priorResolves.map((prevResolve) => () => prevResolve(priorHadSet)),
              () => resolve(),
            ];
            existing.rejects.push(reject);
          } else {
            existing.type = "set";
            // Incremental shallow merge for multi-key columns
            const mergedKeys =
              existing.item?.keys || cleanItem.keys
                ? { ...(existing.item?.keys ?? {}), ...(cleanItem.keys ?? {}) }
                : undefined;
            existing.item = {
              ...cleanItem,
              keys: mergedKeys,
              validatedColumns: existing.item?.keys ? undefined : cleanItem.validatedColumns,
              ttlMs: cleanItem.ttlMs,
              enqueuedAt: cleanItem.enqueuedAt,
              skipCache: cleanItem.skipCache ?? false,
            };
            existing.resolves.push(() => resolve());
            existing.rejects.push(reject);
          }
        } else {
          this.pendingMap.set(strKey, {
            key: cleanItem.key,
            type: "set",
            item: cleanItem,
            resolves: [() => resolve()],
            rejects: [reject],
          });
        }
      } else {
        // Sequential mode: keep every operation independently
        this.pendingList.push({
          key: cleanItem.key,
          type: "set",
          item: cleanItem,
          resolves: [() => resolve()],
          rejects: [reject],
        });
      }

      this.checkFlushConditions();
    });
  }

  /**
   * Enqueues or merges a delete operation for a key into the micro-batch buffer.
   */
  async enqueueDelete(key: string | number): Promise<boolean> {
    while (this.pendingCount >= this.maxBufferSize) {
      await this.flush();
    }

    this.currentSeq++;

    return new Promise<boolean>((resolve, reject) => {
      const strKey = String(key);
      if (this.coalesceEnabled) {
        const existing = this.pendingMap.get(strKey);
        if (existing) {
          if (existing.type === "set") {
            const hadPriorSet = true;
            const prevResolves = existing.resolves;
            existing.type = "delete";
            existing.item = undefined;
            existing.hadPriorSetInSameWindow = hadPriorSet;
            existing.resolves = [
              ...prevResolves.map((r) => () => r()),
              (delResult?: boolean) => resolve(delResult ?? true),
            ];
            existing.rejects.push(reject);
          } else {
            // Already a pending delete; append resolution handler instead of resolving early!
            existing.resolves.push((delResult?: boolean) => resolve(delResult ?? false));
            existing.rejects.push(reject);
          }
        } else {
          this.pendingMap.set(strKey, {
            key,
            type: "delete",
            hadPriorSetInSameWindow: false,
            resolves: [(delResult?: boolean) => resolve(delResult ?? false)],
            rejects: [reject],
          });
        }
      } else {
        this.pendingList.push({
          key,
          type: "delete",
          hadPriorSetInSameWindow: false,
          resolves: [(delResult?: boolean) => resolve(delResult ?? false)],
          rejects: [reject],
        });
      }

      this.checkFlushConditions();
    });
  }

  /**
   * Synchronously checks if a key has a pending operation in the in-memory buffer.
   */
  hasPending(key: string | number): boolean {
    if (this.coalesceEnabled) {
      return this.pendingMap.has(String(key));
    }
    const strKey = String(key);
    return this.pendingList.some((item) => String(item.key) === strKey);
  }

  /**
   * Retrieves the in-memory buffered operation for a key, if any.
   */
  getPending(key: string | number): PendingBatchItem<V> | undefined {
    if (this.coalesceEnabled) {
      return this.pendingMap.get(String(key));
    }
    const strKey = String(key);
    for (let i = this.pendingList.length - 1; i >= 0; i--) {
      if (String(this.pendingList[i]!.key) === strKey) {
        return this.pendingList[i];
      }
    }
    return undefined;
  }

  /**
   * Retrieves a key from the in-flight snapshot currently being written to storage, if any.
   * Enables 0-RTT point lookup while a flush is processing without blocking unrelated reads.
   */
  getInFlight(key: string | number): PendingBatchItem<V> | undefined {
    return this.inFlightSnapshot?.get(String(key));
  }

  /**
   * Current number of queued items waiting in buffer.
   */
  get pendingCount(): number {
    return this.coalesceEnabled ? this.pendingMap.size : this.pendingList.length;
  }

  /**
   * Whether a batch flush is currently in progress.
   */
  get isFlushingNow(): boolean {
    return this.activeFlushPromise !== undefined;
  }

  private checkFlushConditions(): void {
    if (this.pendingCount >= this.maxBatchSize) {
      void this.triggerFlush();
      return;
    }
    if (this.adaptive && !this.activeFlushPromise) {
      if (!this.microtaskScheduled) {
        this.microtaskScheduled = true;
        queueMicrotask(() => {
          this.microtaskScheduled = false;
          if (this.pendingCount > 0) {
            void this.triggerFlush();
          }
        });
      }
      return;
    }
    if (!this.timer && !this.microtaskScheduled) {
      this.timer = setTimeout(() => {
        this.timer = null;
        void this.triggerFlush();
      }, this.maxWaitMs);
    }
  }

  private async triggerFlush(): Promise<void> {
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    try {
      await this.flush();
    } catch {
      // Background timer flush errors are dispatched to per-item promises.
    }
  }

  /**
   * Immediately flushes all queued writes/deletes to the database.
   * Guarantees all items enqueued prior to this call have completed disk/db persistence.
   */
  async flush(): Promise<void> {
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }

    const targetSeq = this.currentSeq;
    if (this.pendingCount === 0 && this.completedSeq >= targetSeq) {
      if (this.activeFlushPromise) {
        await this.activeFlushPromise;
      }
      return;
    }

    while (this.completedSeq < targetSeq) {
      if (!this.activeFlushPromise) {
        this.activeFlushPromise = this.executeFlush();
      }
      try {
        await this.activeFlushPromise;
      } catch (err) {
        // Only reject if our targetSeq fell within the failed batch; newer enqueued items remain pending
        if (this.completedSeq >= targetSeq) {
          throw err;
        }
      }
    }
  }

  private async executeFlush(): Promise<void> {
    if (this.pendingCount === 0) {
      this.activeFlushPromise = undefined;
      return;
    }

    const batchSeq = this.currentSeq;
    let snapshot: PendingBatchItem<V>[];

    if (this.coalesceEnabled) {
      snapshot = Array.from(this.pendingMap.values());
      this.pendingMap.clear();
      // Crucial: sort by key deterministically to eliminate PostgreSQL row-lock deadlocks
      snapshot.sort((a, b) => compareKeysDeterministic(a.key, b.key));
    } else {
      snapshot = this.pendingList.slice();
      this.pendingList = [];
    }

    // Set in-flight snapshot map for 0-RTT point queries during write execution
    const inFlightMap = new Map<string, PendingBatchItem<V>>();
    for (const op of snapshot) {
      inFlightMap.set(String(op.key), op);
    }
    this.inFlightSnapshot = inFlightMap;

    const sets: BatchSetItem<V>[] = [];
    const deletes: (string | number)[] = [];
    const operations: BatchOpItem<V>[] = [];

    for (const op of snapshot) {
      operations.push({
        type: op.type,
        key: op.key,
        item: op.item,
      });
      if (op.type === "set" && op.item) {
        sets.push(op.item);
      } else if (op.type === "delete") {
        deletes.push(op.key);
      }
    }

    try {
      const result = await this.flushHandler({
        sets,
        deletes,
        operations,
        sqlAggregation: this.sqlAggregation,
      });

      const deletedSet =
        result && typeof result === "object" && result.deletedKeys
          ? result.deletedKeys
          : undefined;
      const deletedIndices =
        result && typeof result === "object" && result.deletedOpIndices
          ? result.deletedOpIndices
          : undefined;

      for (let i = 0; i < snapshot.length; i++) {
        const op = snapshot[i]!;
        if (op.type === "set") {
          for (const resolve of op.resolves) resolve();
        } else if (op.type === "delete") {
          const wasDeleted =
            op.hadPriorSetInSameWindow ||
            (deletedIndices ? deletedIndices.has(i) : deletedSet ? deletedSet.has(op.key) : true);
          for (const resolve of op.resolves) resolve(wasDeleted);
        }
      }
      this.completedSeq = Math.max(this.completedSeq, batchSeq);
    } catch (err) {
      // Zero Error Swallowing: propagate error to every single caller in this batch
      for (const op of snapshot) {
        for (const reject of op.rejects) reject(err);
      }
      this.completedSeq = Math.max(this.completedSeq, batchSeq);
      // Re-throw so callers awaiting table.flush() will never silently swallow errors!
      throw err;
    } finally {
      this.inFlightSnapshot = null;
      this.activeFlushPromise = undefined;

      // If more items accumulated during execution, schedule follow-up flush
      if (this.pendingCount > 0) {
        this.checkFlushConditions();
      }
    }
  }

  /**
   * Cancels any pending buffered items and rejects caller promises.
   */
  clear(error?: Error): void {
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    const err = error ?? new Error("Write buffer cleared");
    const items = this.coalesceEnabled
      ? Array.from(this.pendingMap.values())
      : this.pendingList;

    this.pendingMap.clear();
    this.pendingList = [];
    this.completedSeq = this.currentSeq;

    for (const op of items) {
      for (const rej of op.rejects) {
        rej(err);
      }
    }
  }
}
