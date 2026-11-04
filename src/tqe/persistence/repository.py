"""Repository for durable job lifecycle operations in PostgreSQL with Redis coordination."""

import logging
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from tqe.broker.redis_broker import RedisBroker
from tqe.models import Job, JobStatus
from tqe.persistence.tables import JobEventRecord, JobRecord

logger = logging.getLogger(__name__)


class JobRepository:
    """Handles durable job persistence, idempotency deduplication, and hybrid reads."""

    @staticmethod
    async def submit_job(
        session: AsyncSession,
        broker: RedisBroker,
        job: Job,
    ) -> tuple[Job, bool]:
        """Submits a job: inserts into PostgreSQL first, then enqueues to Redis.

        Returns (job, was_created). If idempotency_key already exists, returns existing job.
        """
        if job.idempotency_key:
            stmt = select(JobRecord).where(JobRecord.idempotency_key == job.idempotency_key)
            result = await session.execute(stmt)
            existing = result.scalar_one_or_none()
            if existing:
                logger.info(
                    "Job deduplicated by idempotency key: %s (id=%s)",
                    job.idempotency_key,
                    existing.id,
                )
                existing_job = Job(
                    id=existing.id,
                    task=existing.task,
                    payload=existing.payload,
                    queue=existing.queue,
                    priority=existing.priority,
                    max_attempts=existing.max_attempts,
                    timeout_seconds=existing.timeout_seconds,
                    delay_seconds=existing.delay_seconds,
                    run_at=existing.run_at,
                    idempotency_key=existing.idempotency_key,
                    status=JobStatus(existing.status),
                    attempts=existing.attempts,
                    worker_id=existing.worker_id,
                    created_at=existing.created_at,
                    enqueued_at=existing.enqueued_at,
                    started_at=existing.started_at,
                    completed_at=existing.completed_at,
                    failed_at=existing.failed_at,
                    last_error=existing.last_error,
                    traceback=existing.traceback,
                    result=existing.result,
                    version=existing.version,
                )
                return existing_job, False

        record = JobRecord(
            id=job.id,
            task=job.task,
            queue=job.queue,
            priority=job.priority,
            max_attempts=job.max_attempts,
            timeout_seconds=job.timeout_seconds,
            delay_seconds=job.delay_seconds,
            run_at=job.run_at,
            idempotency_key=job.idempotency_key,
            status=job.status.value,
            attempts=job.attempts,
            worker_id=job.worker_id,
            created_at=job.created_at,
            enqueued_at=job.enqueued_at,
            payload=job.payload,
            version=job.version,
        )

        session.add(record)
        try:
            await session.commit()
        except IntegrityError:
            await session.rollback()
            if job.idempotency_key:
                stmt = select(JobRecord).where(JobRecord.idempotency_key == job.idempotency_key)
                res = await session.execute(stmt)
                existing = res.scalar_one_or_none()
                if existing:
                    return Job(
                        id=existing.id,
                        task=existing.task,
                        payload=existing.payload,
                        queue=existing.queue,
                        priority=existing.priority,
                        status=JobStatus(existing.status),
                    ), False
            raise

        # Step 2: Enqueue to Redis
        try:
            await broker.enqueue(job)
        except Exception as e:
            logger.warning(
                "Failed to enqueue job %s to Redis: %s. Preserved in Postgres for reconciler.",
                job.id,
                e,
            )

        return job, True

    @staticmethod
    async def submit_batch(
        session: AsyncSession,
        broker: RedisBroker,
        jobs: list[Job],
    ) -> list[Job]:
        """Submits up to 1000 jobs in a single database transaction, then enqueues to Redis."""
        if not jobs:
            return []

        records = [
            JobRecord(
                id=j.id,
                task=j.task,
                queue=j.queue,
                priority=j.priority,
                max_attempts=j.max_attempts,
                timeout_seconds=j.timeout_seconds,
                delay_seconds=j.delay_seconds,
                run_at=j.run_at,
                idempotency_key=j.idempotency_key,
                status=j.status.value,
                attempts=j.attempts,
                worker_id=j.worker_id,
                created_at=j.created_at,
                enqueued_at=j.enqueued_at,
                payload=j.payload,
                version=j.version,
            )
            for j in jobs
        ]

        session.add_all(records)
        await session.commit()

        # Enqueue to Redis
        for j in jobs:
            try:
                await broker.enqueue(j)
            except Exception as e:
                logger.warning("Redis enqueue failed for batch job %s: %s", j.id, e)

        return jobs

    @staticmethod
    async def get_job(
        session: AsyncSession,
        broker: RedisBroker,
        job_id: str,
    ) -> dict[str, Any] | None:
        """Prefers Redis for fresh status, falling back to PostgreSQL."""
        # 1. Try Redis first
        raw = await broker.get_job(job_id)
        if raw:
            return raw

        # 2. Fall back to PostgreSQL
        stmt = select(JobRecord).where(JobRecord.id == job_id)
        result = await session.execute(stmt)
        record = result.scalar_one_or_none()
        if not record:
            return None

        return {
            "id": record.id,
            "task": record.task,
            "queue": record.queue,
            "priority": record.priority,
            "max_attempts": record.max_attempts,
            "timeout_seconds": record.timeout_seconds,
            "status": record.status,
            "attempts": record.attempts,
            "worker_id": record.worker_id,
            "created_at": int(record.created_at.timestamp() * 1000),
            "enqueued_at": int(record.enqueued_at.timestamp() * 1000),
            "started_at": int(record.started_at.timestamp() * 1000) if record.started_at else None,
            "completed_at": int(record.completed_at.timestamp() * 1000)
            if record.completed_at
            else None,
            "failed_at": int(record.failed_at.timestamp() * 1000) if record.failed_at else None,
            "last_error": record.last_error,
            "traceback": record.traceback,
            "payload": record.payload,
            "result": record.result,
            "version": record.version,
        }

    @staticmethod
    async def get_job_timeline(
        session: AsyncSession,
        job_id: str,
    ) -> list[dict[str, Any]]:
        """Retrieves audit timeline of lifecycle events for a job."""
        stmt = (
            select(JobEventRecord)
            .where(JobEventRecord.job_id == job_id)
            .order_by(JobEventRecord.timestamp.asc())
        )
        result = await session.execute(stmt)
        records = result.scalars().all()
        return [
            {
                "event_id": r.event_id,
                "event_type": r.event_type,
                "version": r.version,
                "timestamp": r.timestamp.isoformat(),
                "worker_id": r.worker_id,
                "error": r.error,
                "result": r.result,
                "details": r.details,
            }
            for r in records
        ]

    @staticmethod
    async def list_jobs(
        session: AsyncSession,
        queue: str | None = None,
        status: str | None = None,
        task: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        """Lists jobs from PostgreSQL with optional filtering."""
        stmt = select(JobRecord).order_by(JobRecord.created_at.desc()).limit(limit).offset(offset)
        if queue:
            stmt = stmt.where(JobRecord.queue == queue)
        if status:
            stmt = stmt.where(JobRecord.status == status)
        if task:
            stmt = stmt.where(JobRecord.task == task)

        result = await session.execute(stmt)
        records = result.scalars().all()
        return [
            {
                "id": r.id,
                "task": r.task,
                "queue": r.queue,
                "priority": r.priority,
                "status": r.status,
                "attempts": r.attempts,
                "created_at": r.created_at.isoformat(),
                "last_error": r.last_error,
            }
            for r in records
        ]
