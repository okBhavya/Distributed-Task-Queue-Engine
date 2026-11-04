"""Liveness and readiness health endpoints."""

import logging
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from tqe.api.deps import get_broker, get_db_session
from tqe.broker.redis_broker import RedisBroker

logger = logging.getLogger(__name__)

router = APIRouter(tags=["Health"])


@router.get("/healthz", summary="Liveness probe")
async def healthz() -> dict[str, str]:
    """Return process liveness."""
    return {"status": "ok"}


@router.get("/readyz", summary="Readiness probe")
async def readyz(
    broker: RedisBroker = Depends(get_broker),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    """Check connectivity to Redis and PostgreSQL."""
    redis_ok = False
    postgres_ok = False
    errors: list[str] = []

    try:
        await broker.client.ping()
        redis_ok = True
    except Exception as exc:
        logger.warning("Readiness Redis ping failed: %s", exc)
        errors.append(f"redis: {exc}")

    try:
        await session.execute(text("SELECT 1"))
        postgres_ok = True
    except Exception as exc:
        logger.warning("Readiness Postgres query failed: %s", exc)
        errors.append(f"postgres: {exc}")

    if not (redis_ok and postgres_ok):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={
                "status": "degraded",
                "redis": redis_ok,
                "postgres": postgres_ok,
                "errors": errors,
            },
        )

    return {"status": "ready", "redis": True, "postgres": True}
