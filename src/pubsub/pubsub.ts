// Cross-instance Pub/Sub & Key Watching implementation (docs/SPEC.md §25)
import { EventEmitter } from "node:events";
import { randomUUID } from "node:crypto";
import type { KVDB } from "../core/kvdb.js";
import type { Table } from "../core/table.js";
import { deserialize, serializeFast } from "../core/serializer.js";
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
  private readonly tableName: string;
  private readonly eventTable: Table<PubSubMessage>;
  private readonly onError?: PubSubOptions["onError"];
  private readonly localBus = new EventEmitter();
  private readonly channelSubscribers = new Map<string, Set<SubscriberEntry>>();
  private readonly nativeChannelUnsubs = new Map<string, () => Promise<void>>();
  private readonly nativePendingSub = new Map<string, Promise<void>>();
  private readonly instanceId = randomUUID();
  private pollTimer?: NodeJS.Timeout;
  private isPolling = false;
  private lastProcessedTimestamp = Date.now();
  private continuationCursor?: { ts: number; id: string };
  private burstQuietUntil = 0;
  private subscriptionEpoch = 0;
  private driverCheckPending = false;
  private usingNativeTransport = false;
  private readonly seenIds = new Map<string, number>();
  private seqCounter = 0;
  private readonly pollIntervalMs: number;
  private currentPollDelayMs: number;
  private isClosed = false;
  private indexEnsured = false;

  constructor(db: KVDB, options: PubSubOptions = {}) {
    this.tableName = options.tableName ?? DEFAULT_PUBSUB_TABLE;
    this.onError = options.onError;
    this.eventTable = db.table<PubSubMessage>(
      this.tableName,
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
        await driver.nativePublish(this.nativeChannelName(channel), serializeFast(wireMessage));
      } else {
        await this.eventTable.set(id, wireMessage as unknown as PubSubMessage, { ttlMs: MESSAGE_TTL_MS });
      }
    } catch (err) {
      // Best-effort cross-instance publish
      this.reportError(err, "publish");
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
        void Promise.resolve(handler(payload as T, msg as PubSubMessage<T>)).catch((err) => {
          this.reportError(err, "handler");
        });
      } catch (err) {
        // Isolate synchronous subscriber errors so other listeners still receive events.
        this.reportError(err, "handler");
      }
    };
    const entry: SubscriberEntry = {
      handler: (payload, msg) => handler(payload as T, msg as PubSubMessage<T>),
    };

    let subs = this.channelSubscribers.get(channel);
    if (!subs) {
      subs = new Set();
      this.channelSubscribers.set(channel, subs);
      // Reset continuation cursor so a newly subscribed channel isn't skipped behind another channel's page cursor.
      this.subscriptionEpoch += 1;
      this.continuationCursor = undefined;
      this.burstQuietUntil = 0;
    }
    subs.add(entry);
    this.localBus.on(`channel:${channel}`, busListener);

    try {
      await this.ensureCrossInstanceTransport(channel);
    } catch (err) {
      this.reportError(err, "subscribe");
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
            await nativeUnsub().catch((err) => this.reportError(err, "subscribe"));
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
    this.continuationCursor = undefined;
    this.driverCheckPending = false;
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

  private nativeChannelName(channel: string): string {
    return `${this.tableName}:${channel}`;
  }

  private reportError(
    err: unknown,
    context: "publish" | "poll" | "subscribe" | "handler",
  ): void {
    if (!this.onError) return;
    try {
      this.onError(err, context);
    } catch {
      // Never allow error reporter callback to disrupt PubSub internals.
    }
  }

  private async ensureCrossInstanceTransport(channel: string): Promise<void> {
    if (this.isClosed) return;
    let driver: Awaited<ReturnType<Table<PubSubMessage>["getDriver"]>>;
    try {
      driver = await this.eventTable.getDriver();
    } catch (err) {
      // Fallback to polling temporarily if driver lookup fails transiently, and retry later
      this.reportError(err, "subscribe");
      this.driverCheckPending = true;
      this.usingNativeTransport = false;
      this.ensurePolling();
      return;
    }

    if (driver.nativeSubscribe) {
      if (this.nativeChannelUnsubs.has(channel)) {
        this.usingNativeTransport = true;
        this.stopPolling();
        return;
      }
      let pending = this.nativePendingSub.get(channel);
      if (!pending) {
        pending = (async () => {
          const unsub = await driver.nativeSubscribe!(this.nativeChannelName(channel), (rawJson) => {
            if (this.isClosed) return;
            try {
              const msg = deserialize<PubSubMessage<unknown> & { _sender?: string }>(rawJson);
              if (!msg || typeof msg !== "object" || msg._sender === this.instanceId) return;
              const { _sender: _ignored, ...publicMsg } = msg;
              const handlers = this.channelSubscribers.get(channel);
              if (handlers && handlers.size > 0) {
                for (const h of [...handlers]) {
                  Promise.resolve()
                    .then(() => h.handler(publicMsg.payload, publicMsg))
                    .catch((err) => this.reportError(err, "handler"));
                }
              }
            } catch (err) {
              // Ignore malformed payload
              this.reportError(err, "subscribe");
            }
          });
          if (this.isClosed || !this.channelSubscribers.has(channel)) {
            await unsub().catch((err) => this.reportError(err, "subscribe"));
            return;
          }
          this.nativeChannelUnsubs.set(channel, unsub);
        })().finally(() => {
          this.nativePendingSub.delete(channel);
        });
        this.nativePendingSub.set(channel, pending);
      }
      await pending;
      if (!this.isClosed && this.nativeChannelUnsubs.has(channel)) {
        this.usingNativeTransport = true;
        this.stopPolling();
      }
      return;
    }

    this.usingNativeTransport = false;
    this.ensurePolling();
  }

  private ensurePolling(): void {
    if (this.pollTimer || this.isClosed) return;
    if (!this.indexEnsured) {
      this.indexEnsured = true;
      this.eventTable.ensureIndex("timestamp").catch((err) => {
        this.indexEnsured = false;
        this.reportError(err, "poll");
      });
    }
    this.scheduleNextPoll();
  }

  private scheduleNextPoll(): void {
    if (
      this.pollTimer ||
      this.isClosed ||
      this.channelSubscribers.size === 0 ||
      this.usingNativeTransport
    ) {
      return;
    }
    this.pollTimer = setTimeout(() => {
      this.pollTimer = undefined;
      void this.pollEvents()
        .catch((err) => this.reportError(err, "poll"))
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
    this.continuationCursor = undefined;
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
      if (this.driverCheckPending) {
        try {
          const driver = await this.eventTable.getDriver();
          this.driverCheckPending = false;
          if (driver.nativeSubscribe) {
            const channels = Array.from(this.channelSubscribers.keys());
            const results = await Promise.allSettled(
              channels.map((ch) => this.ensureCrossInstanceTransport(ch)),
            );
            if (results.every((r) => r.status === "fulfilled")) {
              this.usingNativeTransport = true;
              this.stopPolling();
              return;
            }
            this.usingNativeTransport = false;
            this.driverCheckPending = true;
          }
        } catch (err) {
          // Driver still unavailable; keep polling timer active and retry next tick
          this.reportError(err, "poll");
          return;
        }
      }

      const startSubEpoch = this.subscriptionEpoch;
      const hadCursor = this.continuationCursor !== undefined;
      if (hadCursor && this.burstQuietUntil > 0 && Date.now() >= this.burstQuietUntil) {
        this.continuationCursor = undefined;
        this.burstQuietUntil = 0;
      }

      const BATCH_LIMIT = 100;
      const MAX_BATCHES_PER_TICK = 10;
      const minTs = Math.max(0, this.lastProcessedTimestamp - CLOCK_SKEW_MS);
      this.pruneSeenIds(minTs);

      let pageTs = this.continuationCursor ? this.continuationCursor.ts : minTs;
      let pageId: string | undefined = this.continuationCursor?.id;
      let hasMore = false;
      let completedScan = false;

      for (let batch = 0; batch < MAX_BATCHES_PER_TICK; batch++) {
        if (this.isClosed || this.channelSubscribers.size === 0) break;

        const activeChannels = Array.from(this.channelSubscribers.keys());
        const timeWhere =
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
        const where = {
          $and: [{ channel: { $in: activeChannels } }, timeWhere],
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
        if (!records || records.length === 0) {
          hasMore = false;
          completedScan = true;
          break;
        }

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

          const { _sender: _ignored, ...publicMsg } = msg;
          const handlers = this.channelSubscribers.get(msg.channel);
          if (handlers && handlers.size > 0) {
            for (const h of [...handlers]) {
              Promise.resolve()
                .then(() => h.handler(publicMsg.payload, publicMsg))
                .catch((err) => this.reportError(err, "handler"));
            }
          }
        }

        completedScan = true;
        if (records.length < BATCH_LIMIT || !progressed) {
          hasMore = false;
          break;
        }
        hasMore = true;
      }

      if (
        completedScan &&
        !this.isClosed &&
        this.channelSubscribers.size > 0 &&
        this.subscriptionEpoch === startSubEpoch
      ) {
        if (hasMore && pageId !== undefined) {
          this.continuationCursor = { ts: pageTs, id: pageId };
          this.burstQuietUntil = 0;
        } else if (hadCursor && pageId !== undefined) {
          // Hold at the burst tail until CLOCK_SKEW_MS elapses to avoid re-scanning 1,000+ seen msgs every idle tick.
          this.continuationCursor = { ts: pageTs, id: pageId };
          if (this.burstQuietUntil === 0) {
            this.burstQuietUntil = Date.now() + CLOCK_SKEW_MS;
          }
        } else {
          this.continuationCursor = undefined;
          this.burstQuietUntil = 0;
        }
      }
    } catch (err) {
      // Best-effort polling
      this.reportError(err, "poll");
    } finally {
      const maxIdleDelay = Math.max(this.pollIntervalMs * 4, 250);
      this.currentPollDelayMs = processedAny || Boolean(this.continuationCursor)
        ? this.pollIntervalMs
        : Math.min(maxIdleDelay, Math.ceil(this.currentPollDelayMs * 1.5));
      this.isPolling = false;
    }
  }
}
