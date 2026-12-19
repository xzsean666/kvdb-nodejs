// Cross-instance Pub/Sub & Key Watching implementation (docs/SPEC.md §25)
import { EventEmitter } from "node:events";
import { randomUUID } from "node:crypto";
import type { KVDB } from "../core/kvdb.js";
import type { Table } from "../core/table.js";
import { deserialize } from "../core/serializer.js";
import type {
  PubSubMessage,
  PubSubOptions,
  Subscription,
  MessageHandler,
} from "./types.js";

const DEFAULT_PUBSUB_TABLE = "_kvdb_pubsub_events";
const DEFAULT_POLL_INTERVAL_MS = 50;
const MESSAGE_TTL_MS = 60_000; // 60 seconds event retention
const CLOCK_SKEW_MS = 2_000; // Sliding lookback window to tolerate cross-node clock skew
const MAX_SEEN_IDS = 10_000; // Bounded dedup cache cap

interface SubscriberEntry {
  handler: MessageHandler<unknown>;
}

export class PubSubManager {
  private readonly eventTable: Table<PubSubMessage>;
  private readonly localBus = new EventEmitter();
  private readonly channelSubscribers = new Map<string, Set<SubscriberEntry>>();
  private readonly nativeChannelUnsubs = new Map<string, () => Promise<void>>();
  private readonly nativePendingSub = new Map<string, Promise<void>>();
  private readonly instanceId = randomUUID();
  private pollTimer?: NodeJS.Timeout;
  private isPolling = false;
  private lastProcessedTimestamp = Date.now();
  private readonly seenIds = new Map<string, number>();
  private seqCounter = 0;
  private readonly pollIntervalMs: number;
  private currentPollDelayMs: number;
  private isClosed = false;
  private indexEnsured = false;

  constructor(db: KVDB, options: PubSubOptions = {}) {
    this.eventTable = db.table<PubSubMessage>(
      options.tableName ?? DEFAULT_PUBSUB_TABLE,
      { autoBatch: false, cache: false, internal: true },
    );
    const interval = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
    this.pollIntervalMs =
      Number.isFinite(interval) && interval > 0 ? interval : DEFAULT_POLL_INTERVAL_MS;
    this.currentPollDelayMs = this.pollIntervalMs;
    this.localBus.setMaxListeners(100);
  }

  /**
   * Publish a message to a channel.
   * Immediately delivers to in-process subscribers, and broadcasts to cross-instance subscribers.
   */
  async publish<T = unknown>(channel: string, payload: T): Promise<number> {
    if (this.isClosed) return 0;
    const now = Date.now();
    this.seqCounter = (this.seqCounter + 1) % 1_000_000;
    const id = `${String(now).padStart(15, "0")}_${String(this.seqCounter).padStart(6, "0")}_${randomUUID().slice(0, 8)}`;

    const localMessage: PubSubMessage<T> = {
      channel,
      payload,
      timestamp: now,
      id,
    };
    const wireMessage: PubSubMessage<T> & { _sender?: string } = {
      ...localMessage,
      _sender: this.instanceId,
    };

    // 1. Instant in-process delivery (without leaking internal `_sender`)
    this.localBus.emit(`channel:${channel}`, payload, localMessage);

    // 2. Cross-instance delivery: prefer native driver pub/sub (e.g., Redis PUBLISH), else event table.
    // Best-effort: local delivery already succeeded and transport errors do not reject publish().
    this.currentPollDelayMs = this.pollIntervalMs;
    try {
      const driver = await this.eventTable.getDriver();
      if (driver.nativePublish) {
        await driver.nativePublish(channel, JSON.stringify(wireMessage));
      } else {
        await this.eventTable.set(id, wireMessage as unknown as PubSubMessage, { ttlMs: MESSAGE_TTL_MS });
      }
    } catch {
      // Best-effort cross-instance publish
    }

    return this.channelSubscribers.get(channel)?.size ?? 0;
  }

  /**
   * Subscribe to messages on a given channel.
   */
  async subscribe<T = unknown>(
    channel: string,
    handler: MessageHandler<T>,
  ): Promise<Subscription> {
    if (this.isClosed) {
      throw new Error("PubSubManager has been closed");
    }

    const busListener = (payload: unknown, msg: PubSubMessage<unknown>) => {
      try {
        void Promise.resolve(handler(payload as T, msg as PubSubMessage<T>)).catch(() => {});
      } catch {
        // Isolate synchronous subscriber errors so other listeners still receive events.
      }
    };
    const entry: SubscriberEntry = {
      handler: (payload, msg) => handler(payload as T, msg as PubSubMessage<T>),
    };

    let subs = this.channelSubscribers.get(channel);
    if (!subs) {
      subs = new Set();
      this.channelSubscribers.set(channel, subs);
    }
    subs.add(entry);
    this.localBus.on(`channel:${channel}`, busListener);

    try {
      await this.ensureCrossInstanceTransport(channel);
    } catch (err) {
      this.localBus.off(`channel:${channel}`, busListener);
      subs.delete(entry);
      if (subs.size === 0) this.channelSubscribers.delete(channel);
      throw err;
    }

    const unsubscribe = async (): Promise<void> => {
      this.localBus.off(`channel:${channel}`, busListener);
      const set = this.channelSubscribers.get(channel);
      if (set) {
        set.delete(entry);
        if (set.size === 0) {
          this.channelSubscribers.delete(channel);
          const nativeUnsub = this.nativeChannelUnsubs.get(channel);
          if (nativeUnsub) {
            this.nativeChannelUnsubs.delete(channel);
            await nativeUnsub().catch(() => {});
          }
        }
      }
      if (this.channelSubscribers.size === 0) {
        this.stopPolling();
      }
    };

    if (this.isClosed) {
      await unsubscribe();
      throw new Error("PubSubManager has been closed");
    }

    return {
      channel,
      unsubscribe,
      async [Symbol.asyncDispose]() {
        await unsubscribe().catch(() => {});
      },
    };
  }

  /**
   * Close the PubSub manager and stop polling timers / native subscriptions.
   */
  async close(): Promise<void> {
    this.isClosed = true;
    this.stopPolling();
    const pendingSubs = Array.from(this.nativePendingSub.values());
    if (pendingSubs.length > 0) {
      await Promise.allSettled(pendingSubs);
    }
    const unsubs = Array.from(this.nativeChannelUnsubs.values());
    this.nativeChannelUnsubs.clear();
    this.nativePendingSub.clear();
    if (unsubs.length > 0) {
      await Promise.allSettled(unsubs.map((fn) => fn()));
    }
    this.localBus.removeAllListeners();
    this.channelSubscribers.clear();
    this.seenIds.clear();
  }

  private async ensureCrossInstanceTransport(channel: string): Promise<void> {
    if (this.isClosed) return;
    let driver: Awaited<ReturnType<Table<PubSubMessage>["getDriver"]>>;
    try {
      driver = await this.eventTable.getDriver();
    } catch {
      // Fallback to polling if driver lookup fails transiently
      this.ensurePolling();
      return;
    }

    if (driver.nativeSubscribe) {
      if (this.nativeChannelUnsubs.has(channel)) return;
      let pending = this.nativePendingSub.get(channel);
      if (!pending) {
        pending = (async () => {
          const unsub = await driver.nativeSubscribe!(channel, (rawJson) => {
            if (this.isClosed) return;
            try {
              const msg = deserialize<PubSubMessage<unknown> & { _sender?: string }>(rawJson);
              if (!msg || typeof msg !== "object" || msg._sender === this.instanceId) return;
              const handlers = this.channelSubscribers.get(channel);
              if (handlers && handlers.size > 0) {
                for (const h of [...handlers]) {
                  Promise.resolve()
                    .then(() => h.handler(msg.payload, msg))
                    .catch(() => {});
                }
              }
            } catch {
              // Ignore malformed payload
            }
          });
          if (this.isClosed || !this.channelSubscribers.has(channel)) {
            await unsub().catch(() => {});
            return;
          }
          this.nativeChannelUnsubs.set(channel, unsub);
        })().finally(() => {
          this.nativePendingSub.delete(channel);
        });
        this.nativePendingSub.set(channel, pending);
      }
      await pending;
      return;
    }

    this.ensurePolling();
  }

  private ensurePolling(): void {
    if (this.pollTimer || this.isClosed) return;
    if (!this.indexEnsured) {
      this.indexEnsured = true;
      this.eventTable.ensureIndex("timestamp").catch(() => {
        this.indexEnsured = false;
      });
    }
    this.scheduleNextPoll();
  }

  private scheduleNextPoll(): void {
    if (this.pollTimer || this.isClosed || this.channelSubscribers.size === 0) return;
    this.pollTimer = setTimeout(() => {
      this.pollTimer = undefined;
      void this.pollEvents()
        .catch(() => {})
        .finally(() => {
          this.scheduleNextPoll();
        });
    }, this.currentPollDelayMs);
    this.pollTimer.unref?.();
  }

  private stopPolling(): void {
    if (this.pollTimer) {
      clearTimeout(this.pollTimer);
      this.pollTimer = undefined;
    }
    this.currentPollDelayMs = this.pollIntervalMs;
  }

  private pruneSeenIds(cutoff: number): void {
    for (const [id, ts] of this.seenIds) {
      if (ts < cutoff) {
        this.seenIds.delete(id);
      }
    }
    while (this.seenIds.size > MAX_SEEN_IDS) {
      const oldestKey = this.seenIds.keys().next().value;
      if (oldestKey === undefined) break;
      this.seenIds.delete(oldestKey);
    }
  }

  private recordSeen(id: string, timestamp: number): void {
    this.seenIds.set(id, timestamp);
    if (this.seenIds.size > MAX_SEEN_IDS) {
      this.pruneSeenIds(Math.max(0, this.lastProcessedTimestamp - CLOCK_SKEW_MS));
    }
  }

  private async pollEvents(): Promise<void> {
    if (this.isClosed || this.isPolling || this.channelSubscribers.size === 0) return;
    this.isPolling = true;
    let processedAny = false;

    try {
      const BATCH_LIMIT = 100;
      const MAX_BATCHES_PER_TICK = 10;
      const minTs = Math.max(0, this.lastProcessedTimestamp - CLOCK_SKEW_MS);
      this.pruneSeenIds(minTs);

      let pageTs = minTs;
      let pageId: string | undefined;

      for (let batch = 0; batch < MAX_BATCHES_PER_TICK; batch++) {
        if (this.isClosed || this.channelSubscribers.size === 0) break;

        const where =
          pageId !== undefined
            ? {
                $or: [
                  { timestamp: { $gt: pageTs } },
                  {
                    timestamp: pageTs,
                    id: { $gt: pageId },
                  },
                ],
              }
            : {
                timestamp: { $gte: pageTs },
              };

        const records = await this.eventTable.find({
          where,
          limit: BATCH_LIMIT,
          sort: [
            { path: "timestamp", direction: "asc" },
            { path: "id", direction: "asc" },
          ],
        });

        if (this.isClosed || this.channelSubscribers.size === 0) break;
        if (!records || records.length === 0) break;

        let progressed = false;
        for (const rec of records) {
          const msg = rec.value as (PubSubMessage<unknown> & { _sender?: string }) | undefined;
          if (!msg || typeof msg.timestamp !== "number" || typeof msg.id !== "string") continue;

          pageTs = msg.timestamp;
          pageId = msg.id;
          progressed = true;

          if (msg.timestamp > this.lastProcessedTimestamp) {
            this.lastProcessedTimestamp = msg.timestamp;
          }

          if (this.seenIds.has(msg.id)) {
            continue;
          }
          this.recordSeen(msg.id, msg.timestamp);

          if (msg._sender === this.instanceId) {
            continue;
          }
          processedAny = true;

          const handlers = this.channelSubscribers.get(msg.channel);
          if (handlers && handlers.size > 0) {
            for (const h of [...handlers]) {
              Promise.resolve()
                .then(() => h.handler(msg.payload, msg))
                .catch(() => {});
            }
          }
        }

        if (records.length < BATCH_LIMIT || !progressed) break;
      }
    } catch {
      // Best-effort polling
    } finally {
      const maxIdleDelay = Math.max(this.pollIntervalMs * 4, 250);
      this.currentPollDelayMs = processedAny
        ? this.pollIntervalMs
        : Math.min(maxIdleDelay, Math.ceil(this.currentPollDelayMs * 1.5));
      this.isPolling = false;
    }
  }
}
