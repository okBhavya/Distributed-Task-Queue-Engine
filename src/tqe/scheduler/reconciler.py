"""Reconciler service that detects missing jobs from Redis and re-enqueues them from Postgres."""

import asyncio
import logging
from datetime import UTC, datetime, timedelta

from sqlalchemy import select

from tqe.broker.redis_broker import RedisBroker
from tqe.config import settings
from tqe.models import Job, JobStatus
from tqe.persistence.db import get_async_session
from tqe.persistence.tables import JobRecord

logger = logging.getLogger(__name__)


class Reconciler:
    """Finds queued/running jobs in PostgreSQL that are missing from Redis and restores them."""

    def __init__(
        self,
        broker: RedisBroker,
        interval: float | None = None,
        grace_period: float | None = None,
        page_size: int = 100,
    ) -> None:
        self.broker = broker
        self.interval = interval or settings.scheduler_reconcile_interval
        self.grace_period = grace_period or settings.scheduler_reconcile_grace_period
        self.page_size = page_size
        self._running = False

    async def run_once(self) -> int:
        """Runs a single reconciliation pass."""
        cutoff = datetime.now(UTC) - timedelta(seconds=self.grace_period)
        reconciled_count = 0

        async with get_async_session() as session:
            stmt = (
                select(JobRecord)
                .where(
                    JobRecord.status.in_(["queued", "running"]),
                    JobRecord.enqueued_at < cutoff,
                )
                .limit(self.page_size)
            )
            result = await session.execute(stmt)
            candidate_jobs = result.scalars().all()

            for job_rec in candidate_jobs:
                # Check if Redis still knows about this job
                raw_redis = await self.broker.get_job(job_rec.id)
                if not raw_redis:
                    # Job was lost from Redis! Re-enqueue from PostgreSQL durable record
                    logger.warning(
                        "Reconciler found lost job in Postgres not present in Redis: %s (task=%s)",
                        job_rec.id,
                        job_rec.task,
                    )
                    reconciled_job = Job(
                        id=job_rec.id,
                        task=job_rec.task,
                        payload=job_rec.payload,
                        queue=job_rec.queue,
                        priority=job_rec.priority,
                        max_attempts=job_rec.max_attempts,
                        timeout_seconds=job_rec.timeout_seconds,
                        delay_seconds=job_rec.delay_seconds,
                        run_at=job_rec.run_at,
                        idempotency_key=job_rec.idempotency_key,
                        status=JobStatus.QUEUED,
                        attempts=job_rec.attempts,
                        version=job_rec.version + 1,
                    )
                    await self.broker.enqueue(reconciled_job)
                    reconciled_count += 1

        if reconciled_count > 0:
            logger.info("Reconciler successfully restored %d jobs to Redis", reconciled_count)

        return reconciled_count

    async def run(self) -> None:
        """Continuous reconciliation loop."""
        self._running = True
        while self._running:
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("Reconciler error: %s", e)
            await asyncio.sleep(self.interval)

    def stop(self) -> None:
        self._running = False
