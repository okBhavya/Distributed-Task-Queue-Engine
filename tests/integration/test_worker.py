import asyncio
from collections.abc import AsyncIterator

import pytest

from tqe.broker.redis_broker import RedisBroker
from tqe.config import settings
from tqe.models import Job
from tqe.worker.registry import TaskRegistry, task
from tqe.worker.runner import WorkerRunner


@pytest.fixture
async def broker() -> AsyncIterator[RedisBroker]:
    b = RedisBroker(settings.redis_url)
    await b.client.flushdb()
    yield b
    await b.client.flushdb()
    await b.close()


@pytest.mark.asyncio
async def test_worker_processes_job_success(broker: RedisBroker) -> None:
    q = "w-success"
    job = Job(task="noop", payload={}, queue=q)
    await broker.enqueue(job)

    runner = WorkerRunner(queues=[q], concurrency=2, redis_url=settings.redis_url)
    runner_task = asyncio.create_task(runner.run())

    # Wait for completion
    for _ in range(50):
        await asyncio.sleep(0.05)
        raw = await broker.get_job(job.id)
        if raw and raw.get("status") == "completed":
            break

    runner._stopping = True
    await runner_task

    raw = await broker.get_job(job.id)
    assert raw is not None
    assert raw["status"] == "completed"


@pytest.mark.asyncio
async def test_worker_priority_order_processing(broker: RedisBroker) -> None:
    q = "w-prio"
    execution_order: list[int] = []

    reg = TaskRegistry()

    @task(name="record_prio", registry=reg)
    async def record_prio(payload: dict[str, int]) -> dict[str, int]:
        execution_order.append(payload["p"])
        return payload

    # Enqueue low priority first, then high priority
    await broker.enqueue(Job(task="record_prio", payload={"p": 8}, queue=q, priority=8))
    await broker.enqueue(Job(task="record_prio", payload={"p": 4}, queue=q, priority=4))
    await broker.enqueue(Job(task="record_prio", payload={"p": 0}, queue=q, priority=0))

    runner = WorkerRunner(queues=[q], concurrency=1, redis_url=settings.redis_url, registry=reg)
    runner_task = asyncio.create_task(runner.run())

    for _ in range(50):
        await asyncio.sleep(0.05)
        if len(execution_order) == 3:
            break

    runner._stopping = True
    await runner_task

    assert execution_order == [0, 4, 8]


@pytest.mark.asyncio
async def test_worker_retry_then_success(broker: RedisBroker) -> None:
    q = "w-retry-succ"
    attempts_seen: list[int] = []
    reg = TaskRegistry()

    @task(name="fail_once", max_attempts=3, base_backoff_ms=10, max_backoff_ms=20, registry=reg)
    async def fail_once(payload: dict[str, int]) -> str:
        attempts_seen.append(1)
        if len(attempts_seen) == 1:
            raise RuntimeError("First attempt fails")
        return "success"

    job = Job(task="fail_once", queue=q, max_attempts=3)
    await broker.enqueue(job)

    runner = WorkerRunner(queues=[q], concurrency=1, redis_url=settings.redis_url, registry=reg)
    runner_task = asyncio.create_task(runner.run())

    # Wait for first attempt failure
    for _ in range(50):
        await asyncio.sleep(0.05)
        raw = await broker.get_job(job.id)
        if raw and raw.get("status") == "queued" and int(raw.get("attempts", 0)) == 1:
            break

    # Promote delayed retry job
    await asyncio.sleep(0.05)
    await broker.promote_due(q)

    # Wait for second attempt success
    for _ in range(50):
        await asyncio.sleep(0.05)
        raw = await broker.get_job(job.id)
        if raw and raw.get("status") == "completed":
            break

    runner._stopping = True
    await runner_task

    raw = await broker.get_job(job.id)
    assert raw is not None
    assert raw["status"] == "completed"
    assert len(attempts_seen) == 2


@pytest.mark.asyncio
async def test_worker_retry_then_dlq(broker: RedisBroker) -> None:
    q = "w-dlq"
    job = Job(task="always_fail", queue=q, max_attempts=2)
    await broker.enqueue(job)

    runner = WorkerRunner(queues=[q], concurrency=1, redis_url=settings.redis_url)
    runner_task = asyncio.create_task(runner.run())

    # Attempt 1
    for _ in range(50):
        await asyncio.sleep(0.05)
        raw = await broker.get_job(job.id)
        if raw and int(raw.get("attempts", 0)) == 1:
            break

    # Promote retry
    await asyncio.sleep(0.08)
    await broker.promote_due(q)

    # Attempt 2 -> DLQ
    for _ in range(50):
        await asyncio.sleep(0.05)
        raw = await broker.get_job(job.id)
        if raw and raw.get("status") == "dead_letter":
            break

    runner._stopping = True
    await runner_task

    raw = await broker.get_job(job.id)
    assert raw is not None
    assert raw["status"] == "dead_letter"
    assert "Intentional permanent failure" in raw.get("last_error", "")


@pytest.mark.asyncio
async def test_worker_sigkill_redelivery(broker: RedisBroker) -> None:
    """Simulates worker crash/SIGKILL and tests that lease expiry redelivers the job."""
    q = "w-sigkill"
    job = Job(task="noop", queue=q, max_attempts=2)
    await broker.enqueue(job)

    # Worker 1 claims job with short lease duration (50ms) and 'crashes'
    claimed = await broker.claim(q, worker_id="crashed-worker", count=1, lease_duration_ms=50)
    assert len(claimed) == 1
    assert claimed[0].id == job.id

    # Wait for lease to expire
    await asyncio.sleep(0.08)

    # Reaper (or scheduler) reaps the expired lease
    reaped = await broker.reap_expired(q, grace_ms=0)
    assert reaped == 1

    # Worker 2 starts up, claims the redelivered job and finishes it
    runner = WorkerRunner(queues=[q], concurrency=1, redis_url=settings.redis_url)
    runner_task = asyncio.create_task(runner.run())

    for _ in range(50):
        await asyncio.sleep(0.05)
        raw = await broker.get_job(job.id)
        if raw and raw.get("status") == "completed":
            break

    runner._stopping = True
    await runner_task

    raw = await broker.get_job(job.id)
    assert raw is not None
    assert raw["status"] == "completed"
    assert int(raw["attempts"]) == 2


@pytest.mark.asyncio
async def test_worker_graceful_shutdown_releases_jobs(broker: RedisBroker) -> None:
    q = "w-graceful"
    job = Job(task="sleep_ms", payload={"duration_ms": 2000}, queue=q, max_attempts=3)
    await broker.enqueue(job)

    runner = WorkerRunner(queues=[q], concurrency=1, redis_url=settings.redis_url, grace_period=0.1)
    runner_task = asyncio.create_task(runner.run())

    # Wait until worker claims job
    for _ in range(50):
        await asyncio.sleep(0.05)
        if len(runner.in_flight) == 1:
            break

    assert len(runner.in_flight) == 1
    # Trigger shutdown while job is still sleeping
    runner._stopping = True
    runner._stop_event.set()
    await runner_task

    # The in-flight job should have been released back to ready without burning attempt
    raw = await broker.get_job(job.id)
    assert raw is not None
    assert raw["status"] == "queued"
    assert int(raw["attempts"]) == 0


@pytest.mark.asyncio
async def test_worker_timeout_handling(broker: RedisBroker) -> None:
    q = "w-timeout"
    reg = TaskRegistry()

    @task(name="slow_task", timeout_seconds=0.05, max_attempts=2, registry=reg)
    async def slow_task(payload: dict[str, int]) -> None:
        await asyncio.sleep(0.5)

    job = Job(task="slow_task", queue=q, timeout_seconds=0.05, max_attempts=2)
    await broker.enqueue(job)

    runner = WorkerRunner(queues=[q], concurrency=1, redis_url=settings.redis_url, registry=reg)
    runner_task = asyncio.create_task(runner.run())

    for _ in range(50):
        await asyncio.sleep(0.05)
        raw = await broker.get_job(job.id)
        if raw and "timed out" in raw.get("last_error", ""):
            break

    runner._stopping = True
    await runner_task

    raw = await broker.get_job(job.id)
    assert raw is not None
    assert "timed out" in raw.get("last_error", "")


@pytest.mark.asyncio
async def test_worker_non_retryable_error(broker: RedisBroker) -> None:
    q = "w-non-retryable"
    job = Job(
        task="send_email_sim",
        payload={"invalid_address": True, "to": "bad"},
        queue=q,
        max_attempts=5,
    )
    await broker.enqueue(job)

    runner = WorkerRunner(queues=[q], concurrency=1, redis_url=settings.redis_url)
    runner_task = asyncio.create_task(runner.run())

    for _ in range(50):
        await asyncio.sleep(0.05)
        raw = await broker.get_job(job.id)
        if raw and raw.get("status") == "dead_letter":
            break

    runner._stopping = True
    await runner_task

    raw = await broker.get_job(job.id)
    assert raw is not None
    assert raw["status"] == "dead_letter"
    assert "Invalid email address" in raw.get("last_error", "")


@pytest.mark.asyncio
async def test_worker_cpu_bound_task(broker: RedisBroker) -> None:
    q = "w-cpu"
    job = Job(task="cpu_hash", payload={"rounds": 1000}, queue=q)
    await broker.enqueue(job)

    runner = WorkerRunner(queues=[q], concurrency=1, redis_url=settings.redis_url)
    runner_task = asyncio.create_task(runner.run())

    for _ in range(50):
        await asyncio.sleep(0.05)
        raw = await broker.get_job(job.id)
        if raw and raw.get("status") == "completed":
            break

    runner._stopping = True
    await runner_task

    raw = await broker.get_job(job.id)
    assert raw is not None
    assert raw["status"] == "completed"
    assert "digest" in raw.get("result", "")
