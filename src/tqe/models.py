from datetime import UTC, datetime
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field


class JobStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    DEAD_LETTER = "dead_letter"
    CANCELLED = "cancelled"


class JobEventType(StrEnum):
    ENQUEUED = "enqueued"
    CLAIMED = "claimed"
    COMPLETED = "completed"
    RETRY = "retry"
    DEAD_LETTERED = "dead_lettered"
    CANCELLED = "cancelled"
    REAPED = "reaped"
    REQUEUED = "requeued"


class Job(BaseModel):
    """Core domain model representing a background job."""

    model_config = ConfigDict(extra="ignore")

    id: str = Field(default_factory=lambda: str(uuid4()))
    task: str
    payload: dict[str, Any] = Field(default_factory=dict)
    queue: str = "default"
    priority: int = 4  # 0 (highest) to 9 (lowest)
    max_attempts: int = 3
    timeout_seconds: float = 60.0
    delay_seconds: float = 0.0
    run_at: datetime | None = None
    idempotency_key: str | None = None

    # Mutable state fields
    status: JobStatus = JobStatus.QUEUED
    attempts: int = 0
    lease_token: str | None = None
    worker_id: str | None = None
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    enqueued_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    started_at: datetime | None = None
    completed_at: datetime | None = None
    failed_at: datetime | None = None
    last_error: str | None = None
    traceback: str | None = None
    result: Any = None
    version: int = 1


class JobEvent(BaseModel):
    """Event emitted into the Redis stream for the persistence layer."""

    model_config = ConfigDict(extra="ignore")

    event_id: str = Field(default_factory=lambda: str(uuid4()))
    job_id: str
    event_type: JobEventType
    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))
    version: int
    worker_id: str | None = None
    error: str | None = None
    traceback: str | None = None
    result: Any = None
    details: dict[str, Any] = Field(default_factory=dict)
