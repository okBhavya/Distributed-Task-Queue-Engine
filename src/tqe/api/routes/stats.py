"""Aggregated metrics and timeseries endpoints for dashboard and monitoring."""

import logging
from typing import Any

from fastapi import APIRouter, Depends, Query

from tqe.api.deps import get_metrics_collector
from tqe.scheduler.metrics_collector import MetricsCollector

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/stats", tags=["Stats"])


@router.get("/snapshot", summary="Real-time system snapshot")
async def get_stats_snapshot(
    collector: MetricsCollector = Depends(get_metrics_collector),
) -> dict[str, Any]:
    """Single-flight cached snapshot of all queue depths, throughput,
    and latencies (<100ms cache)."""
    return await collector.get_snapshot(cache_ttl_ms=100)


@router.get("/timeseries", summary="Recent metric timeseries")
async def get_stats_timeseries(
    window_seconds: int = Query(default=60, ge=5, le=3600, description="Window in seconds"),
    collector: MetricsCollector = Depends(get_metrics_collector),
) -> dict[str, Any]:
    """Retrieve historical throughput and latency metrics for charts."""
    return await collector.get_recent_metrics(window_seconds=window_seconds)
