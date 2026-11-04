"""Dead-letter queue (DLQ) inspection, requeue, and purge endpoints."""

import contextlib
import json
import logging
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Query

from tqe.api.deps import get_broker
from tqe.api.schemas import (
    DLQItem,
    DLQPurgeResponse,
    DLQRequeueRequest,
    DLQRequeueResponse,
)
from tqe.broker.keys import dlq_key
from tqe.broker.redis_broker import RedisBroker

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/dlq", tags=["DLQ"])


@router.get("", response_model=list[DLQItem], summary="Inspect dead-letter jobs")
async def list_dlq_jobs(
    queue: str = Query(default="default", description="Queue name"),
    limit: int = Query(default=50, ge=1, le=200, description="Max jobs to return"),
    broker: RedisBroker = Depends(get_broker),
) -> list[DLQItem]:
    """Retrieve jobs currently parked in the dead-letter queue."""
    key = dlq_key(queue)
    # ZRANGE dlq 0 limit-1
    job_ids = await broker.client.zrange(key, 0, limit - 1)
    if not job_ids:
        return []

    items: list[DLQItem] = []
    pipe = broker.client.pipeline()
    for jid in job_ids:
        pipe.hgetall(f"tqe:job:{jid}")
    results = await pipe.execute()

    for jid, raw in zip(job_ids, results, strict=False):
        if not raw:
            continue

        raw_payload = raw.get("payload", "{}")
        try:
            payload = json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
        except Exception:
            payload = {}

        failed_at_val = raw.get("failed_at")
        failed_at_dt: datetime | None = None
        if failed_at_val:
            with contextlib.suppress(Exception):
                failed_at_dt = datetime.fromtimestamp(float(failed_at_val) / 1000.0, tz=UTC)

        items.append(
            DLQItem(
                id=jid,
                task=raw.get("task", "unknown"),
                queue=raw.get("queue", queue),
                attempts=int(raw.get("attempts", 0)),
                max_attempts=int(raw.get("max_attempts", 3)),
                failed_at=failed_at_dt,
                last_error=raw.get("last_error"),
                traceback=raw.get("traceback"),
                payload=payload,
            )
        )

    return items


@router.post("/requeue", response_model=DLQRequeueResponse, summary="Requeue dead letters")
async def requeue_dlq(
    request: DLQRequeueRequest,
    broker: RedisBroker = Depends(get_broker),
) -> DLQRequeueResponse:
    """Requeue a specific dead letter or batch of dead letters back to the ready queue."""
    requeued_ids: list[str] = []
    if request.job_id:
        success, _ = await broker.requeue_dlq(request.job_id, request.queue, reset_attempts=True)
        if success:
            requeued_ids.append(request.job_id)
    else:
        key = dlq_key(request.queue)
        job_ids = await broker.client.zrange(key, 0, request.limit - 1)
        for jid in job_ids:
            success, _ = await broker.requeue_dlq(jid, request.queue, reset_attempts=True)
            if success:
                requeued_ids.append(jid)

    return DLQRequeueResponse(
        requeued_count=len(requeued_ids),
        job_ids=requeued_ids,
    )


@router.delete("", response_model=DLQPurgeResponse, summary="Purge dead-letter queue")
async def purge_dlq(
    queue: str = Query(default="default", description="Queue name to purge"),
    broker: RedisBroker = Depends(get_broker),
) -> DLQPurgeResponse:
    """Permanently delete dead letters for a queue from Redis."""
    key = dlq_key(queue)
    count = await broker.client.zcard(key)
    if count > 0:
        await broker.client.delete(key)
    return DLQPurgeResponse(purged_count=count)
