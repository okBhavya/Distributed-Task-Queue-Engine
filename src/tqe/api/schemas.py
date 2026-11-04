"""Pydantic v2 schemas for TQE REST API."""

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class JobCreateRequest(BaseModel):
    """Schema for submitting a single job."""

    task: str = Field(..., min_length=1, max_length=100, examples=["noop"])
    payload: dict[str, Any] = Field(default_factory=dict, examples=[{"item_id": 42}])
    queue: str = Field(default="default", min_length=1, max_length=100, examples=["default"])
    priority: int = Field(default=5, ge=0, le=9, description="0 is highest, 9 is lowest")
    delay_seconds: float = Field(default=0.0, ge=0.0, description="Delay in seconds before ready")
    run_at: datetime | None = Field(default=None, description="Absolute scheduled run time")
    max_attempts: int = Field(default=3, ge=1, le=50, description="Max execution attempts")
    timeout_seconds: float = Field(
        default=60.0, gt=0.0, description="Per-attempt execution timeout"
    )
    idempotency_key: str | None = Field(default=None, max_length=255, examples=["unique-req-12345"])


class JobBatchCreateRequest(BaseModel):
    """Schema for batch submitting up to 1000 jobs."""

    jobs: list[JobCreateRequest] = Field(..., min_length=1, max_length=1000)


class JobResponse(BaseModel):
    """Schema for job details."""

    id: str
    task: str
    payload: dict[str, Any] = Field(default_factory=dict)
    queue: str
    priority: int
    max_attempts: int
    timeout_seconds: float
    delay_seconds: float
    run_at: datetime | None = None
    idempotency_key: str | None = None
    status: str
    attempts: int = 0
    worker_id: str | None = None
    created_at: datetime
    enqueued_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
    failed_at: datetime | None = None
    last_error: str | None = None
    traceback: str | None = None
    result: Any | None = None
    version: int = 1


class JobDetailResponse(JobResponse):
    """Schema for job details with audit event timeline."""

    timeline: list[dict[str, Any]] = Field(default_factory=list)


class JobListResponse(BaseModel):
    """Paginated job list response."""

    items: list[JobResponse]
    total: int
    limit: int
    offset: int


class QueueStats(BaseModel):
    """State counts for a single named queue."""

    name: str
    ready: int = 0
    delayed: int = 0
    processing: int = 0
    dlq: int = 0
    total: int = 0


class WorkerStats(BaseModel):
    """Metadata and heartbeats for an active worker."""

    worker_id: str
    hostname: str
    pid: int
    concurrency: int
    active_jobs: int
    in_flight_job_ids: list[str] = Field(default_factory=list)
    processed_count: int
    failed_count: int
    started_at: float
    last_heartbeat: float
    uptime_seconds: float
    status: str = "active"


class DLQItem(BaseModel):
    """Dead letter queue record."""

    id: str
    task: str
    queue: str
    attempts: int
    max_attempts: int
    failed_at: datetime | None = None
    last_error: str | None = None
    traceback: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)


class DLQRequeueRequest(BaseModel):
    """Request to requeue jobs from the dead-letter queue."""

    queue: str = "default"
    job_id: str | None = None
    limit: int = Field(default=100, ge=1, le=1000)


class DLQRequeueResponse(BaseModel):
    """Response of DLQ requeue operation."""

    requeued_count: int
    job_ids: list[str] = Field(default_factory=list)


class DLQPurgeResponse(BaseModel):
    """Response of DLQ purge operation."""

    purged_count: int


class ErrorResponse(BaseModel):
    """Standard RFC-compliant error model."""

    detail: str
    error_code: str
