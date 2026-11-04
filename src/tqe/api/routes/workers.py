"""Worker inspection and telemetry endpoints."""

import json
import logging
import time

from fastapi import APIRouter, Depends

from tqe.api.deps import get_broker
from tqe.api.schemas import WorkerStats
from tqe.broker.redis_broker import RedisBroker

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/workers", tags=["Workers"])


@router.get("", response_model=list[WorkerStats], summary="List registered workers and health")
async def list_workers(
    broker: RedisBroker = Depends(get_broker),
) -> list[WorkerStats]:
    """Scan and retrieve metadata for all alive workers from Redis."""
    workers: list[WorkerStats] = []
    cursor = 0
    worker_keys: list[str] = []

    while True:
        cursor, keys = await broker.client.scan(cursor=cursor, match="tqe:worker:*", count=100)
        worker_keys.extend(keys)
        if cursor == 0:
            break

    if not worker_keys:
        return []

    now = time.time()
    pipe = broker.client.pipeline()
    for k in worker_keys:
        pipe.hgetall(k)
    results = await pipe.execute()

    for k, data in zip(worker_keys, results, strict=False):
        if not data:
            continue

        worker_id = data.get("worker_id", k.replace("tqe:worker:", ""))
        hostname = data.get("hostname", "unknown")
        pid = int(data.get("pid", 0))
        concurrency = int(data.get("concurrency", 1))

        in_flight_raw = data.get("in_flight_job_ids", "[]")
        try:
            in_flight = json.loads(in_flight_raw) if isinstance(in_flight_raw, str) else []
        except Exception:
            in_flight = []

        processed = int(data.get("processed_count", 0))
        failed = int(data.get("failed_count", 0))
        started_at = float(data.get("started_at", now))
        last_hb = float(data.get("last_heartbeat", now))

        uptime = max(0.0, now - started_at)
        time_since_hb = now - last_hb
        status_val = (
            "active" if time_since_hb < 5.0 else ("stale" if time_since_hb < 15.0 else "dead")
        )

        workers.append(
            WorkerStats(
                worker_id=worker_id,
                hostname=hostname,
                pid=pid,
                concurrency=concurrency,
                active_jobs=len(in_flight),
                in_flight_job_ids=in_flight,
                processed_count=processed,
                failed_count=failed,
                started_at=started_at,
                last_heartbeat=last_hb,
                uptime_seconds=uptime,
                status=status_val,
            )
        )

    workers.sort(key=lambda w: w.worker_id)
    return workers
