"""Integration tests for FastAPI REST API endpoints."""

from collections.abc import AsyncIterator

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete

from tqe.api.app import app
from tqe.api.deps import close_dependencies
from tqe.broker.redis_broker import RedisBroker
from tqe.config import settings
from tqe.persistence.db import get_async_session, reset_engine
from tqe.persistence.tables import JobEventRecord, JobRecord


@pytest.fixture
async def api_client() -> AsyncIterator[AsyncClient]:
    """Test client using ASGITransport against the FastAPI app."""
    await close_dependencies()
    await reset_engine()
    b = RedisBroker(settings.redis_url)
    await b.client.flushdb()

    # Clear Postgres tables
    async with get_async_session() as session:
        await session.execute(delete(JobEventRecord))
        await session.execute(delete(JobRecord))
        await session.commit()

    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        yield client

    await b.client.flushdb()
    await b.close()
    await close_dependencies()
    await reset_engine()


@pytest.mark.asyncio
async def test_health_and_readiness(api_client: AsyncClient) -> None:
    """Test healthz and readyz probes."""
    resp = await api_client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}

    resp = await api_client.get("/readyz")
    assert resp.status_code == 200
    data = resp.json()
    assert data["status"] == "ready"
    assert data["redis"] is True
    assert data["postgres"] is True


@pytest.mark.asyncio
async def test_submit_job_and_idempotency(api_client: AsyncClient) -> None:
    """Test single job submission and idempotency deduplication."""
    payload = {
        "task": "noop",
        "payload": {"hello": "world"},
        "queue": "api-test",
        "priority": 2,
        "idempotency_key": "unique-idem-1",
    }
    resp = await api_client.post("/api/v1/jobs", json=payload)
    assert resp.status_code == 201
    job_data = resp.json()
    assert job_data["task"] == "noop"
    assert job_data["queue"] == "api-test"
    assert job_data["priority"] == 2
    assert job_data["status"] == "queued"
    job_id = job_data["id"]

    # Submit again with same idempotency key
    resp2 = await api_client.post("/api/v1/jobs", json=payload)
    assert resp2.status_code == 201
    assert resp2.json()["id"] == job_id


@pytest.mark.asyncio
async def test_batch_submission(api_client: AsyncClient) -> None:
    """Test batch submission endpoint."""
    batch_data = {
        "jobs": [
            {"task": "noop", "payload": {"i": i}, "queue": "batch-test", "priority": 5}
            for i in range(10)
        ]
    }
    resp = await api_client.post("/api/v1/jobs/batch", json=batch_data)
    assert resp.status_code == 201
    jobs = resp.json()
    assert len(jobs) == 10


@pytest.mark.asyncio
async def test_get_job_and_timeline(api_client: AsyncClient) -> None:
    """Test retrieving job details with event timeline."""
    create_resp = await api_client.post(
        "/api/v1/jobs",
        json={"task": "noop", "payload": {"foo": "bar"}, "queue": "timeline-q"},
    )
    assert create_resp.status_code == 201
    job_id = create_resp.json()["id"]

    get_resp = await api_client.get(f"/api/v1/jobs/{job_id}")
    assert get_resp.status_code == 200
    data = get_resp.json()
    assert data["id"] == job_id
    assert "timeline" in data

    # Not found case
    not_found = await api_client.get("/api/v1/jobs/non-existent-uuid")
    assert not_found.status_code == 404


@pytest.mark.asyncio
async def test_cancel_job(api_client: AsyncClient) -> None:
    """Test cancelling an enqueued job."""
    create_resp = await api_client.post(
        "/api/v1/jobs", json={"task": "noop", "payload": {}, "queue": "cancel-q"}
    )
    job_id = create_resp.json()["id"]

    cancel_resp = await api_client.post(f"/api/v1/jobs/{job_id}/cancel")
    assert cancel_resp.status_code == 200
    assert cancel_resp.json()["job_id"] == job_id


@pytest.mark.asyncio
async def test_list_queues_and_workers(api_client: AsyncClient) -> None:
    """Test inspecting queues and workers."""
    # Submit a job so queue is non-empty
    await api_client.post(
        "/api/v1/jobs", json={"task": "noop", "payload": {}, "queue": "inspect-q"}
    )

    q_resp = await api_client.get("/api/v1/queues")
    assert q_resp.status_code == 200
    queues = q_resp.json()
    q_names = [q["name"] for q in queues]
    assert "inspect-q" in q_names

    w_resp = await api_client.get("/api/v1/workers")
    assert w_resp.status_code == 200
    assert isinstance(w_resp.json(), list)


@pytest.mark.asyncio
async def test_dlq_endpoints(api_client: AsyncClient) -> None:
    """Test DLQ list, requeue, and purge endpoints."""
    # List DLQ (initially empty)
    list_resp = await api_client.get("/api/v1/dlq", params={"queue": "dlq-test"})
    assert list_resp.status_code == 200
    assert list_resp.json() == []

    # Requeue DLQ (no-op on empty)
    req_resp = await api_client.post("/api/v1/dlq/requeue", json={"queue": "dlq-test", "limit": 10})
    assert req_resp.status_code == 200
    assert req_resp.json()["requeued_count"] == 0

    # Purge DLQ
    purge_resp = await api_client.delete("/api/v1/dlq", params={"queue": "dlq-test"})
    assert purge_resp.status_code == 200
    assert purge_resp.json()["purged_count"] == 0


@pytest.mark.asyncio
async def test_stats_endpoints(api_client: AsyncClient) -> None:
    """Test real-time stats snapshot and timeseries."""
    snap_resp = await api_client.get("/api/v1/stats/snapshot")
    assert snap_resp.status_code == 200
    data = snap_resp.json()
    assert "generated_at" in data
    assert "queues" in data
    assert "metrics" in data

    ts_resp = await api_client.get("/api/v1/stats/timeseries", params={"window_seconds": 30})
    assert ts_resp.status_code == 200
    ts_data = ts_resp.json()
    assert "timeseries" in ts_data


@pytest.mark.asyncio
async def test_admission_control_and_payload_limits(api_client: AsyncClient) -> None:
    """Test 429 Too Many Requests on queue depth and 413 on payload limit."""
    # Test payload size limit
    oversized = {"big_string": "x" * (settings.max_payload_bytes + 10)}
    resp_413 = await api_client.post(
        "/api/v1/jobs",
        json={"task": "noop", "payload": oversized, "queue": "default"},
    )
    assert resp_413.status_code == 413

    # Test queue depth limit with monkeypatching settings
    original_depth = settings.max_queue_depth
    try:
        settings.max_queue_depth = 2
        # Fill queue with 2 jobs
        await api_client.post("/api/v1/jobs", json={"task": "noop", "queue": "depth-q"})
        await api_client.post("/api/v1/jobs", json={"task": "noop", "queue": "depth-q"})

        # 3rd job must trigger 429
        resp_429 = await api_client.post("/api/v1/jobs", json={"task": "noop", "queue": "depth-q"})
        assert resp_429.status_code == 429
        assert resp_429.headers.get("Retry-After") == "5"
    finally:
        settings.max_queue_depth = original_depth
