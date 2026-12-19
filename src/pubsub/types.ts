// Pub/Sub & Key Watching types (docs/SPEC.md §25)

export interface PubSubMessage<T = unknown> {
  channel: string;
  payload: T;
  timestamp: number;
  id: string;
}

export interface Subscription {
  readonly channel: string;
  unsubscribe(): Promise<void>;
  /** Automatic unsubscribe hook for `await using sub = ...`. */
  [Symbol.asyncDispose](): Promise<void>;
}

export interface PubSubOptions {
  /**
   * Internal table name used for cross-process durable event broadcasting.
   * Default: "_kvdb_pubsub_events".
   */
  tableName?: string;

  /**
   * Polling interval in milliseconds for cross-instance event detection.
   * Default: 50ms.
   */
  pollIntervalMs?: number;

  /**
   * Optional error hook invoked when publish, poll, subscribe, or handler execution fails.
   */
  onError?: (err: unknown, context: "publish" | "poll" | "subscribe" | "handler") => void;
}

export type MessageHandler<T = unknown> = (payload: T, message: PubSubMessage<T>) => void | Promise<void>;

export interface TableWatchEvent<Value = unknown> {
  key: string;
  value?: Value;
  type: "set" | "delete";
  timestamp: number;
}
