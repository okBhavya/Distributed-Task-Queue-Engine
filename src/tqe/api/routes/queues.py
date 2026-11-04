"""Queue inspection and status endpoints."""

import logging

from fastapi import APIRouter, Depends

from tqe.api.deps import get_broker
from tqe.api.schemas import QueueStats
from tqe.broker.redis_broker import RedisBroker

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/queues", tags=["Queues"])


@router.get("", response_model=list[QueueStats], summary="List all queues and state counts")
async def list_queues(
    broker: RedisBroker = Depends(get_broker),
) -> list[QueueStats]:
    """Scan Redis keys to discover queues and return length breakdown."""
    queue_names: set[str] = set(await broker.list_queues())

    # Discover additional queues from Redis ZSETs if any
    for prefix in ("tqe:ready:*", "tqe:delayed:*", "tqe:processing:*", "tqe:dlq:*"):
        cursor = 0
        while True:
            cursor, keys = await broker.client.scan(cursor=cursor, match=prefix, count=50)
            for k in keys:
                parts = k.split(":", 2)
                if len(parts) >= 3:
                    queue_names.add(parts[2])
            if cursor == 0:
                break

    results: list[QueueStats] = []
    for q in sorted(queue_names):
        lengths = await broker.get_queue_lengths(q)
        ready = lengths.get("ready", 0)
        delayed = lengths.get("delayed", 0)
        processing = lengths.get("processing", 0)
        dlq = lengths.get("dlq", 0)
        total = ready + delayed + processing + dlq

        # If empty and not default, omit if wanted, or include all discovered
        results.append(
            QueueStats(
                name=q,
                ready=ready,
                delayed=delayed,
                processing=processing,
                dlq=dlq,
                total=total,
            )
        )

    return results
