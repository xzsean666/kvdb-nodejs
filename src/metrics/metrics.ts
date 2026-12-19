// Observability & Metrics implementation (docs/SPEC.md §27)
import type {
  DatabaseMetrics,
  LatencyPercentiles,
  MetricEvent,
  MetricHook,
  SlowQueryHandler,
} from "./types.js";

const MAX_LATENCY_SAMPLES = 1000;

export class MetricsCollector {
  private readonly startedAt = Date.now();
  private reads = 0;
  private writes = 0;
  private deletes = 0;
  private errors = 0;
  private cacheHits = 0;
  private cacheMisses = 0;
  private locksAcquired = 0;
  private locksContended = 0;
  private readonly latencySamples = new Float64Array(MAX_LATENCY_SAMPLES);
  private latencyCount = 0;
  private latencyCursor = 0;
  private readonly hooks = new Set<MetricHook>();
  private slowQueryThresholdMs: number | undefined;
  private slowQueryHandler: SlowQueryHandler | undefined;

  configureSlowQuery(thresholdMs?: number, handler?: SlowQueryHandler): void {
    this.slowQueryThresholdMs =
      thresholdMs !== undefined && Number.isFinite(thresholdMs) && thresholdMs >= 0
        ? thresholdMs
        : undefined;
    this.slowQueryHandler = handler;
  }

  recordRead(durationMs: number, success = true, key?: string, namespace?: string, operation = "read"): void {
    this.reads++;
    if (!success) this.errors++;
    this.addSample(durationMs);
    this.emit({ type: "read", durationMs, success, key, namespace, operation });
  }

  recordWrite(durationMs: number, success = true, key?: string, namespace?: string, operation = "write"): void {
    this.writes++;
    if (!success) this.errors++;
    this.addSample(durationMs);
    this.emit({ type: "write", durationMs, success, key, namespace, operation });
  }

  recordDelete(durationMs: number, success = true, key?: string, namespace?: string, operation = "delete"): void {
    this.deletes++;
    if (!success) this.errors++;
    this.addSample(durationMs);
    this.emit({ type: "delete", durationMs, success, key, namespace, operation });
  }

  recordCache(hit: boolean): void {
    if (hit) {
      this.cacheHits++;
    } else {
      this.cacheMisses++;
    }
  }

  recordLock(acquired: boolean, contended: boolean, durationMs?: number): void {
    if (acquired) {
      this.locksAcquired++;
    }
    if (contended) {
      this.locksContended++;
    }
    const recordedDuration =
      durationMs !== undefined && Number.isFinite(durationMs) && durationMs >= 0
        ? durationMs
        : 0;
    if (durationMs !== undefined) {
      this.addSample(durationMs);
    }
    this.emit({
      type: "lock",
      durationMs: recordedDuration,
      success: acquired,
    });
  }

  onMetric(hook: MetricHook): () => void {
    this.hooks.add(hook);
    return () => {
      this.hooks.delete(hook);
    };
  }

  getMetrics(): DatabaseMetrics {
    const totalCache = this.cacheHits + this.cacheMisses;
    const cacheHitRatio = totalCache === 0 ? 0 : Number((this.cacheHits / totalCache).toFixed(4));
    const uptimeSeconds = Math.max(0, Math.floor((Date.now() - this.startedAt) / 1000));

    return {
      reads: this.reads,
      writes: this.writes,
      deletes: this.deletes,
      errors: this.errors,
      cacheHits: this.cacheHits,
      cacheMisses: this.cacheMisses,
      cacheHitRatio,
      latency: this.calculateLatency(),
      locksAcquired: this.locksAcquired,
      locksContended: this.locksContended,
      uptimeSeconds,
    };
  }

  reset(): void {
    this.reads = 0;
    this.writes = 0;
    this.deletes = 0;
    this.errors = 0;
    this.cacheHits = 0;
    this.cacheMisses = 0;
    this.locksAcquired = 0;
    this.locksContended = 0;
    this.latencyCount = 0;
    this.latencyCursor = 0;
  }

  private addSample(durationMs: number): void {
    if (!Number.isFinite(durationMs) || durationMs < 0) return;
    this.latencySamples[this.latencyCursor] = durationMs;
    this.latencyCursor = (this.latencyCursor + 1) % MAX_LATENCY_SAMPLES;
    if (this.latencyCount < MAX_LATENCY_SAMPLES) {
      this.latencyCount++;
    }
  }

  private calculateLatency(): LatencyPercentiles {
    if (this.latencyCount === 0) {
      return { avgMs: 0, p95Ms: 0, p99Ms: 0, maxMs: 0 };
    }

    const active = Array.from(this.latencySamples.subarray(0, this.latencyCount));
    const sorted = active.sort((a, b) => a - b);
    const sum = sorted.reduce((acc, v) => acc + v, 0);
    const avgMs = Number((sum / sorted.length).toFixed(3));

    const p95Index = Math.max(0, Math.min(sorted.length - 1, Math.ceil(sorted.length * 0.95) - 1));
    const p99Index = Math.max(0, Math.min(sorted.length - 1, Math.ceil(sorted.length * 0.99) - 1));

    const p95Ms = Number((sorted[p95Index] ?? 0).toFixed(3));
    const p99Ms = Number((sorted[p99Index] ?? 0).toFixed(3));
    const maxMs = Number((sorted[sorted.length - 1] ?? 0).toFixed(3));

    return { avgMs, p95Ms, p99Ms, maxMs };
  }

  private emit(event: MetricEvent): void {
    if (
      event.type !== "lock" &&
      this.slowQueryHandler &&
      this.slowQueryThresholdMs !== undefined &&
      event.durationMs >= this.slowQueryThresholdMs
    ) {
      try {
        this.slowQueryHandler({
          operation: event.operation ?? event.type,
          type: event.type,
          namespace: event.namespace,
          key: event.key,
          durationMs: Number(event.durationMs.toFixed(3)),
          thresholdMs: this.slowQueryThresholdMs,
          success: event.success,
        });
      } catch {
        // Isolate slow-query logger errors from data path
      }
    }
    if (this.hooks.size === 0) return;
    for (const hook of this.hooks) {
      try {
        hook(event);
      } catch {
        // Isolate subscriber hook errors from the database data path.
      }
    }
  }
}
