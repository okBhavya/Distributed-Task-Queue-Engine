"""Aggregates per-second metrics and computes throughput, latency percentiles, and queue depths."""

import asyncio
import time
from typing import Any

from tqe.broker.keys import metrics_key
from tqe.broker.redis_broker import RedisBroker

WAIT_HISTOGRAM_BUCKETS: list[tuple[str, float]] = [
    ("<5ms", 5.0),
    ("<10ms", 10.0),
    ("<25ms", 25.0),
    ("<50ms", 50.0),
    ("<100ms", 100.0),
    ("<250ms", 250.0),
    ("<500ms", 500.0),
    ("<1s", 1000.0),
    ("<5s", 5000.0),
    (">=5s", 10000.0),
]

RUN_HISTOGRAM_BUCKETS: list[tuple[str, float]] = [
    ("<10ms", 10.0),
    ("<50ms", 50.0),
    ("<100ms", 100.0),
    ("<250ms", 250.0),
    ("<500ms", 500.0),
    ("<1s", 1000.0),
    ("<5s", 5000.0),
    ("<10s", 10000.0),
    (">=10s", 30000.0),
]


def calculate_percentile(
    histogram: dict[str, int],
    buckets: list[tuple[str, float]],
    percentile: float,
) -> float:
    """Calculates percentile (e.g. 0.50, 0.95, 0.99) from histogram bucket counts."""
    total = sum(histogram.get(b_name, 0) for b_name, _ in buckets)
    if total == 0:
        return 0.0

    target = total * percentile
    accumulated = 0
    prev_bound = 0.0

    for b_name, upper_bound in buckets:
        count = histogram.get(b_name, 0)
        accumulated += count
        if accumulated >= target:
            # Linear interpolation within the bucket
            count_in_bucket = count
            excess = accumulated - target
            frac = (count_in_bucket - excess) / max(count_in_bucket, 1)
            return round(prev_bound + frac * (upper_bound - prev_bound), 2)
        prev_bound = upper_bound

    return buckets[-1][1]


class MetricsCollector:
    """Collects and aggregates real-time metrics with single-flight cached snapshots."""

    def __init__(self, broker: RedisBroker) -> None:
        self.broker = broker
        self._cached_snapshot: dict[str, Any] | None = None
        self._cached_at: float = 0.0
        self._cache_lock = asyncio.Lock()

    async def get_recent_metrics(self, window_seconds: int = 60) -> dict[str, Any]:
        """Reads per-second Redis metric buckets for the given time window."""
        now_sec = int(time.time())
        keys = [metrics_key(s) for s in range(now_sec - window_seconds, now_sec)]

        pipe = self.broker.client.pipeline()
        for k in keys:
            pipe.hgetall(k)
        buckets_data = await pipe.execute()

        outcomes: dict[str, int] = {}
        wait_hist: dict[str, int] = {}
        run_hist: dict[str, int] = {}
        timeseries: list[dict[str, Any]] = []

        for offset, raw in enumerate(buckets_data):
            sec = now_sec - window_seconds + offset
            sec_outcomes: dict[str, int] = {}
            for field, val_str in raw.items():
                val = int(val_str)
                if field.startswith("outcome:"):
                    outcome_name = field.split(":", 1)[1]
                    outcomes[outcome_name] = outcomes.get(outcome_name, 0) + val
                    sec_outcomes[outcome_name] = val
                elif field.startswith("wait_hist:"):
                    bucket_name = field.split(":", 1)[1]
                    wait_hist[bucket_name] = wait_hist.get(bucket_name, 0) + val
                elif field.startswith("run_hist:"):
                    bucket_name = field.split(":", 1)[1]
                    run_hist[bucket_name] = run_hist.get(bucket_name, 0) + val

            timeseries.append(
                {
                    "timestamp": sec,
                    "completed": sec_outcomes.get("completed", 0),
                    "failed": sec_outcomes.get("failed_retry", 0)
                    + sec_outcomes.get("dead_letter", 0),
                    "enqueued": sec_outcomes.get("enqueued", 0),
                }
            )

        completed_count = outcomes.get("completed", 0)
        failed_count = outcomes.get("failed_retry", 0) + outcomes.get("dead_letter", 0)
        dead_letter_count = outcomes.get("dead_letter", 0)

        # Scale to jobs/minute if window != 60
        scale = 60.0 / max(window_seconds, 1)
        throughput_per_min = completed_count * scale

        total_finished = completed_count + failed_count
        failure_rate = (failed_count / total_finished * 100.0) if total_finished > 0 else 0.0

        wait_p50 = calculate_percentile(wait_hist, WAIT_HISTOGRAM_BUCKETS, 0.50)
        wait_p95 = calculate_percentile(wait_hist, WAIT_HISTOGRAM_BUCKETS, 0.95)
        wait_p99 = calculate_percentile(wait_hist, WAIT_HISTOGRAM_BUCKETS, 0.99)

        run_p50 = calculate_percentile(run_hist, RUN_HISTOGRAM_BUCKETS, 0.50)
        run_p95 = calculate_percentile(run_hist, RUN_HISTOGRAM_BUCKETS, 0.95)
        run_p99 = calculate_percentile(run_hist, RUN_HISTOGRAM_BUCKETS, 0.99)

        return {
            "window_seconds": window_seconds,
            "throughput_per_min": round(throughput_per_min, 1),
            "completed": completed_count,
            "failed": failed_count,
            "dead_letter": dead_letter_count,
            "failure_rate_pct": round(failure_rate, 2),
            "latency": {
                "queue_wait_ms": {"p50": wait_p50, "p95": wait_p95, "p99": wait_p99},
                "run_time_ms": {"p50": run_p50, "p95": run_p95, "p99": run_p99},
            },
            "timeseries": timeseries,
        }

    async def get_snapshot(self, cache_ttl_ms: int = 100) -> dict[str, Any]:
        """Returns single-flight cached snapshot of system metrics and queue depths."""
        now = time.monotonic()
        if self._cached_snapshot is not None and (now - self._cached_at) * 1000.0 < cache_ttl_ms:
            return self._cached_snapshot

        async with self._cache_lock:
            # Recheck inside lock
            now = time.monotonic()
            if (
                self._cached_snapshot is not None
                and (now - self._cached_at) * 1000.0 < cache_ttl_ms
            ):
                return self._cached_snapshot

            queues = await self.broker.list_queues()
            queue_stats: dict[str, dict[str, int]] = {}
            total_ready = 0
            total_delayed = 0
            total_processing = 0
            total_dlq = 0

            for q in queues:
                lengths = await self.broker.get_queue_lengths(q)
                queue_stats[q] = lengths
                total_ready += lengths["ready"]
                total_delayed += lengths["delayed"]
                total_processing += lengths["processing"]
                total_dlq += lengths["dlq"]

            workers = await self.broker.list_workers()
            active_workers_count = len(workers)

            metrics_60s = await self.get_recent_metrics(window_seconds=60)

            snapshot = {
                "generated_at": int(time.time() * 1000),
                "queues": queue_stats,
                "total_queued": total_ready,
                "total_delayed": total_delayed,
                "total_processing": total_processing,
                "total_dlq": total_dlq,
                "active_workers": active_workers_count,
                "workers": workers,
                "metrics": metrics_60s,
            }
            self._cached_snapshot = snapshot
            self._cached_at = time.monotonic()
            return snapshot
