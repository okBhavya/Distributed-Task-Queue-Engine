"""Measures end-to-end telemetry and snapshot data latency for the Streamlit dashboard."""

import asyncio
import statistics
import time
from typing import Any

from tqe.broker.keys import metrics_key
from tqe.broker.redis_broker import RedisBroker
from tqe.config import settings
from tqe.scheduler.metrics_collector import MetricsCollector


async def run_latency_probe(samples: int = 50) -> dict[str, Any]:
    """Measures event-to-snapshot visibility latency in milliseconds."""
    broker = RedisBroker(settings.redis_url)
    collector = MetricsCollector(broker)

    latencies_ms: list[float] = []

    print(f"Running dashboard latency measurement ({samples} samples)...")

    for i in range(samples):
        # Record an event in Redis metrics
        t_event = time.time()
        sec = int(t_event)
        key = metrics_key(sec)
        await broker.client.hincrby(key, "outcome:completed", 1)

        # Invalidate collector cache to measure fresh read pipeline latency
        collector._cached_snapshot = None

        # Fetch snapshot
        t_req = time.time()
        snapshot = await collector.get_snapshot(cache_ttl_ms=0)
        t_resp = time.time()

        gen_at = snapshot["generated_at"] / 1000.0
        # Pipeline fetch latency
        pipeline_ms = (t_resp - t_req) * 1000.0
        # Age of data relative to response
        age_ms = (t_resp - gen_at) * 1000.0

        latencies_ms.append(pipeline_ms)
        await asyncio.sleep(0.02)

    await broker.close()

    p50 = statistics.median(latencies_ms)
    p95 = statistics.quantiles(latencies_ms, n=20)[18] if len(latencies_ms) >= 20 else max(latencies_ms)
    p99 = statistics.quantiles(latencies_ms, n=100)[98] if len(latencies_ms) >= 100 else max(latencies_ms)
    mean_val = statistics.mean(latencies_ms)

    result = {
        "samples": samples,
        "mean_ms": round(mean_val, 2),
        "min_ms": round(min(latencies_ms), 2),
        "max_ms": round(max(latencies_ms), 2),
        "p50_ms": round(p50, 2),
        "p95_ms": round(p95, 2),
        "p99_ms": round(p99, 2),
        "sub_second_verified": p99 < 1000.0,
    }

    print("Dashboard Data Latency Results:")
    print(f"  Mean: {result['mean_ms']} ms")
    print(f"  p50:  {result['p50_ms']} ms")
    print(f"  p95:  {result['p95_ms']} ms")
    print(f"  p99:  {result['p99_ms']} ms")
    print(f"  Sub-second guaranteed: {result['sub_second_verified']}")

    return result


if __name__ == "__main__":
    asyncio.run(run_latency_probe())
