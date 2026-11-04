"""FastAPI dependency injection providers."""

import logging
from collections.abc import AsyncGenerator

from fastapi import HTTPException, status
from fastapi.exceptions import RequestValidationError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.exceptions import HTTPException as StarletteHTTPException

from tqe.broker.redis_broker import RedisBroker
from tqe.config import settings
from tqe.persistence.db import get_async_session
from tqe.scheduler.metrics_collector import MetricsCollector

logger = logging.getLogger(__name__)

_broker: RedisBroker | None = None
_metrics_collector: MetricsCollector | None = None


async def get_broker() -> RedisBroker:
    """Provide singleton RedisBroker."""
    global _broker
    if _broker is None:
        _broker = RedisBroker(settings.redis_url)
    return _broker


async def get_metrics_collector() -> MetricsCollector:
    """Provide singleton MetricsCollector."""
    global _metrics_collector
    if _metrics_collector is None:
        broker = await get_broker()
        _metrics_collector = MetricsCollector(broker)
    return _metrics_collector


async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    """Provide database session with outage error handling."""
    try:
        async with get_async_session() as session:
            yield session
    except (HTTPException, StarletteHTTPException, RequestValidationError):
        raise
    except (SQLAlchemyError, OSError, ConnectionError) as exc:
        logger.error("Database connection failure: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Database service unavailable for durable operation",
        ) from exc


async def check_admission_control(broker: RedisBroker, queue: str) -> None:
    """Validate queue depth against MAX_QUEUE_DEPTH."""
    try:
        lengths = await broker.get_queue_lengths(queue)
        total = lengths.get("ready", 0) + lengths.get("delayed", 0)
        if total >= settings.max_queue_depth:
            msg = f"Queue '{queue}' depth ({total}) exceeds capacity ({settings.max_queue_depth})"
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail=msg,
                headers={"Retry-After": "5"},
            )
    except HTTPException:
        raise
    except Exception as exc:
        logger.warning("Failed to check queue depth admission control: %s", exc)


async def close_dependencies() -> None:
    """Close singleton resources on app shutdown."""
    global _broker, _metrics_collector
    if _broker is not None:
        await _broker.close()
        _broker = None
    _metrics_collector = None
