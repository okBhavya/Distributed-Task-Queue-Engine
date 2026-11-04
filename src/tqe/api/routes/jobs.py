"""Job management REST endpoints."""

import contextlib
import json
import logging
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from tqe.api.deps import check_admission_control, get_broker, get_db_session
from tqe.api.schemas import (
    JobBatchCreateRequest,
    JobCreateRequest,
    JobDetailResponse,
    JobListResponse,
    JobResponse,
)
from tqe.broker.redis_broker import RedisBroker
from tqe.config import settings
from tqe.models import Job
from tqe.persistence.repository import JobRepository
from tqe.persistence.tables import JobRecord

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/jobs", tags=["Jobs"])


def _validate_payload_size(payload: dict[str, Any]) -> None:
    """Ensure payload size does not exceed MAX_PAYLOAD_BYTES."""
    encoded = json.dumps(payload).encode("utf-8")
    if len(encoded) > settings.max_payload_bytes:
        msg = f"Payload size ({len(encoded)} bytes) exceeds limit ({settings.max_payload_bytes})"
        raise HTTPException(
            status_code=status.HTTP_413_CONTENT_TOO_LARGE,
            detail=msg,
        )


def _to_job_response(data: dict[str, Any] | Job) -> JobResponse:
    """Format job dictionary or Job domain object into JobResponse schema."""
    if isinstance(data, Job):
        return JobResponse(
            id=data.id,
            task=data.task,
            payload=data.payload,
            queue=data.queue,
            priority=data.priority,
            max_attempts=data.max_attempts,
            timeout_seconds=data.timeout_seconds,
            delay_seconds=data.delay_seconds,
            run_at=data.run_at,
            idempotency_key=data.idempotency_key,
            status=data.status.value if hasattr(data.status, "value") else str(data.status),
            attempts=data.attempts,
            worker_id=data.worker_id,
            created_at=data.created_at,
            enqueued_at=data.enqueued_at,
            started_at=data.started_at,
            completed_at=data.completed_at,
            failed_at=data.failed_at,
            last_error=data.last_error,
            traceback=data.traceback,
            result=data.result,
            version=data.version,
        )

    # Convert ms timestamps from Redis / repo dict to datetime if needed
    def parse_ts(val: Any) -> datetime | None:
        if val is None or val == "":
            return None
        if isinstance(val, datetime):
            return val
        try:
            ts_f = float(val)
            if ts_f > 1e11:  # ms
                ts_f = ts_f / 1000.0
            return datetime.fromtimestamp(ts_f, tz=UTC)
        except Exception:
            return None

    created_at = parse_ts(data.get("created_at")) or datetime.now(UTC)
    enqueued_at = parse_ts(data.get("enqueued_at")) or created_at
    started_at = parse_ts(data.get("started_at"))
    completed_at = parse_ts(data.get("completed_at"))
    failed_at = parse_ts(data.get("failed_at"))

    raw_payload = data.get("payload")
    if isinstance(raw_payload, str):
        try:
            raw_payload = json.loads(raw_payload)
        except Exception:
            raw_payload = {}
    elif raw_payload is None:
        raw_payload = {}

    raw_result = data.get("result")
    if isinstance(raw_result, str):
        with contextlib.suppress(Exception):
            raw_result = json.loads(raw_result)

    return JobResponse(
        id=str(data.get("id")),
        task=str(data.get("task")),
        payload=raw_payload,
        queue=str(data.get("queue", "default")),
        priority=int(data.get("priority", 5)),
        max_attempts=int(data.get("max_attempts", 3)),
        timeout_seconds=float(data.get("timeout_seconds", 60.0)),
        delay_seconds=float(data.get("delay_seconds", 0.0)),
        run_at=parse_ts(data.get("run_at")),
        idempotency_key=data.get("idempotency_key"),
        status=str(data.get("status", "queued")),
        attempts=int(data.get("attempts", 0)),
        worker_id=data.get("worker_id"),
        created_at=created_at,
        enqueued_at=enqueued_at,
        started_at=started_at,
        completed_at=completed_at,
        failed_at=failed_at,
        last_error=data.get("last_error"),
        traceback=data.get("traceback"),
        result=raw_result,
        version=int(data.get("version", 1)),
    )


@router.post(
    "",
    response_model=JobResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Submit a single job",
)
async def submit_job(
    request: JobCreateRequest,
    broker: RedisBroker = Depends(get_broker),
    session: AsyncSession = Depends(get_db_session),
) -> JobResponse:
    """Submit a job with priority, delay, timeout, and idempotency guarantees."""
    _validate_payload_size(request.payload)
    await check_admission_control(broker, request.queue)

    domain_job = Job(
        task=request.task,
        payload=request.payload,
        queue=request.queue,
        priority=request.priority,
        delay_seconds=request.delay_seconds,
        run_at=request.run_at,
        max_attempts=request.max_attempts,
        timeout_seconds=request.timeout_seconds,
        idempotency_key=request.idempotency_key,
    )

    persisted_job, _ = await JobRepository.submit_job(session, broker, domain_job)
    return _to_job_response(persisted_job)


@router.post(
    "/batch",
    response_model=list[JobResponse],
    status_code=status.HTTP_201_CREATED,
    summary="Submit up to 1000 jobs in batch",
)
async def submit_jobs_batch(
    request: JobBatchCreateRequest,
    broker: RedisBroker = Depends(get_broker),
    session: AsyncSession = Depends(get_db_session),
) -> list[JobResponse]:
    """Submit a batch of jobs in a single transaction."""
    if not request.jobs:
        return []

    # Check admission control for unique queues in the batch
    queues = {j.queue for j in request.jobs}
    for q in queues:
        await check_admission_control(broker, q)

    domain_jobs: list[Job] = []
    for item in request.jobs:
        _validate_payload_size(item.payload)
        domain_jobs.append(
            Job(
                task=item.task,
                payload=item.payload,
                queue=item.queue,
                priority=item.priority,
                delay_seconds=item.delay_seconds,
                run_at=item.run_at,
                max_attempts=item.max_attempts,
                timeout_seconds=item.timeout_seconds,
                idempotency_key=item.idempotency_key,
            )
        )

    submitted = await JobRepository.submit_batch(session, broker, domain_jobs)
    return [_to_job_response(j) for j in submitted]


@router.get(
    "/{job_id}",
    response_model=JobDetailResponse,
    summary="Get job details and audit event timeline",
)
async def get_job(
    job_id: str,
    broker: RedisBroker = Depends(get_broker),
    session: AsyncSession = Depends(get_db_session),
) -> JobDetailResponse:
    """Fetch fresh status preferring Redis, falling back to PostgreSQL, with event timeline."""
    raw = await JobRepository.get_job(session, broker, job_id)
    if not raw:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job '{job_id}' not found",
        )

    timeline = await JobRepository.get_job_timeline(session, job_id)
    base_response = _to_job_response(raw)

    return JobDetailResponse(
        **base_response.model_dump(),
        timeline=timeline,
    )


@router.get(
    "",
    response_model=JobListResponse,
    summary="List and filter jobs",
)
async def list_jobs(
    queue: str | None = Query(default=None, description="Filter by queue name"),
    status_filter: str | None = Query(
        default=None, alias="status", description="Filter by job status"
    ),
    task: str | None = Query(default=None, description="Filter by task identifier"),
    limit: int = Query(default=50, ge=1, le=200, description="Page limit"),
    offset: int = Query(default=0, ge=0, description="Page offset"),
    session: AsyncSession = Depends(get_db_session),
) -> JobListResponse:
    """Retrieve jobs with keyset/offset pagination and filters."""
    # Count total matching
    count_stmt = select(func.count()).select_from(JobRecord)
    if queue:
        count_stmt = count_stmt.where(JobRecord.queue == queue)
    if status_filter:
        count_stmt = count_stmt.where(JobRecord.status == status_filter)
    if task:
        count_stmt = count_stmt.where(JobRecord.task == task)

    total_count = (await session.execute(count_stmt)).scalar() or 0

    # Query records
    stmt = select(JobRecord).order_by(JobRecord.created_at.desc()).limit(limit).offset(offset)
    if queue:
        stmt = stmt.where(JobRecord.queue == queue)
    if status_filter:
        stmt = stmt.where(JobRecord.status == status_filter)
    if task:
        stmt = stmt.where(JobRecord.task == task)

    result = await session.execute(stmt)
    records = result.scalars().all()

    items = [
        JobResponse(
            id=r.id,
            task=r.task,
            payload=r.payload,
            queue=r.queue,
            priority=r.priority,
            max_attempts=r.max_attempts,
            timeout_seconds=r.timeout_seconds,
            delay_seconds=r.delay_seconds,
            run_at=r.run_at,
            idempotency_key=r.idempotency_key,
            status=r.status,
            attempts=r.attempts,
            worker_id=r.worker_id,
            created_at=r.created_at,
            enqueued_at=r.enqueued_at,
            started_at=r.started_at,
            completed_at=r.completed_at,
            failed_at=r.failed_at,
            last_error=r.last_error,
            traceback=r.traceback,
            result=r.result,
            version=r.version,
        )
        for r in records
    ]

    return JobListResponse(
        items=items,
        total=total_count,
        limit=limit,
        offset=offset,
    )


@router.post(
    "/{job_id}/cancel",
    summary="Cancel a scheduled, ready, or running job",
)
async def cancel_job(
    job_id: str,
    broker: RedisBroker = Depends(get_broker),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    """Cooperatively cancel a job across ready, delayed, and processing queues."""
    raw = await JobRepository.get_job(session, broker, job_id)
    if not raw:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job '{job_id}' not found",
        )

    queue = raw.get("queue", "default")
    cancelled, status_str = await broker.cancel(job_id, queue)
    if not cancelled:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Job '{job_id}' could not be cancelled (status: {status_str})",
        )
    return {"message": "Job cancelled", "job_id": job_id, "status": status_str}


@router.post(
    "/{job_id}/retry",
    summary="Retry a failed or dead-lettered job",
)
async def retry_job(
    job_id: str,
    broker: RedisBroker = Depends(get_broker),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    """Requeue a dead-lettered or failed job for immediate execution."""
    raw = await JobRepository.get_job(session, broker, job_id)
    if not raw:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job '{job_id}' not found",
        )

    queue = raw.get("queue", "default")
    requeued, _ = await broker.requeue_dlq(job_id, queue, reset_attempts=True)
    if not requeued:
        # If not in DLQ set, re-enqueue fresh
        domain_job = Job(
            id=job_id,
            task=raw.get("task", "noop"),
            payload=raw.get("payload", {}),
            queue=queue,
            priority=int(raw.get("priority", 5)),
            max_attempts=int(raw.get("max_attempts", 3)),
            timeout_seconds=float(raw.get("timeout_seconds", 60.0)),
        )
        await broker.enqueue(domain_job)

    return {"message": "Job retry initiated", "job_id": job_id}
