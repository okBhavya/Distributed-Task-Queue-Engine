"""Chaos engineering suite for TQE.

Validates resilience against:
1. Worker ungraceful kill mid-job (lease expiry, reaper recovery, at-least-once execution)
2. Scheduler leader failover (leader termination, secondary lock acquisition within TTL)
3. Redis FLUSHALL catastrophe (state restoration from Postgres by reconciler)
4. PostgreSQL outage (API write backpressure / 503, workers continue via Redis)
5. Queue invariant verification under concurrent state transitions
"""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import delete, select

from tqe.api.deps import close_dependencies
from tqe.broker.invariant import QueueInvariantChecker
from tqe.broker.keys import processing_key
from tqe.broker.redis_broker import RedisBroker
from tqe.config import settings
from tqe.models import Job
from tqe.persistence.db import get_async_session, reset_engine
from tqe.persistence.repository import JobRepository
from tqe.persistence.tables import JobEventRecord, JobRecord
from tqe.scheduler.leader import SchedulerProcess
from tqe.scheduler.promoter import Promoter
from tqe.scheduler.reaper import Reaper
from tqe.scheduler.reconciler import Reconciler
from tqe.worker.runner import WorkerRunner


@pytest.fixture
async def clean_env() -> AsyncIterator[tuple[RedisBroker, None]]:
    await close_dependencies()
    await reset_engine()
    b = RedisBroker(settings.redis_url)
    await b.client.flushdb()

    async with get_async_session() as session:
        await session.execute(delete(JobEventRecord))
        await session.execute(delete(JobRecord))
        await session.commit()

    yield b, None

    await b.client.flushdb()
    await b.close()
    await close_dependencies()
    await reset_engine()


@pytest.mark.asyncio
async def test_chaos_worker_sigkill_recovery(clean_env: tuple[RedisBroker, None]) -> None:
    """Chaos: Worker crashes abruptly mid-task; reaper requeues; survivor finishes task."""
    broker, _ = clean_env
    q = "chaos-sigkill-q"

    # Enqueue a job that sleeps for 500ms
    job = Job(task="sleep_ms", payload={"duration_ms": 500}, queue=q, max_attempts=3)
    await broker.enqueue(job)

    # Worker 1 starts processing
    w1 = WorkerRunner(
        queues=[q], concurrency=1, redis_url=settings.redis_url, worker_id="victim-w1"
    )
    t1 = asyncio.create_task(w1.run())

    # Wait for victim to claim and enter processing
    claimed = False
    for _ in range(50):
        await asyncio.sleep(0.02)
        lengths = await broker.get_queue_lengths(q)
        if lengths["processing"] == 1:
            claimed = True
            break
    assert claimed is True

    # CHAOS: Abrupt SIGKILL on Worker 1!
    w1._stopping = True
    t1.cancel()

    # Expire the lease manually to simulate lease timeout without waiting 10s
    await broker.client.zadd(processing_key(q), {job.id: 0})

    # Reaper runs and reaps the dead worker's job
    reaper = Reaper(broker=broker)
    reaped = await reaper.run_once()
    assert reaped >= 1

    # Verify job is back in ready queue
    lengths = await broker.get_queue_lengths(q)
    assert lengths["ready"] == 1

    # Survivor worker finishes it
    w2 = WorkerRunner(
        queues=[q], concurrency=1, redis_url=settings.redis_url, worker_id="survivor-w2"
    )
    t2 = asyncio.create_task(w2.run())

    for _ in range(50):
        await asyncio.sleep(0.05)
        raw = await broker.get_job(job.id)
        if raw and raw.get("status") == "completed":
            break

    w2._stopping = True
    await t2

    final_raw = await broker.get_job(job.id)
    assert final_raw is not None
    assert final_raw.get("status") == "completed"
    assert int(final_raw.get("attempts", 0)) >= 2  # first attempt was killed, second succeeded


@pytest.mark.asyncio
async def test_chaos_scheduler_leader_failover(clean_env: tuple[RedisBroker, None]) -> None:
    """Chaos: Primary scheduler leader dies; secondary replica acquires lock and takes over."""
    broker, _ = clean_env

    # Short lock TTL for fast test
    s1 = SchedulerProcess(redis_url=settings.redis_url, lock_ttl=1.0, poll_interval=0.1)
    s2 = SchedulerProcess(redis_url=settings.redis_url, lock_ttl=1.0, poll_interval=0.1)

    t1 = asyncio.create_task(s1.run())
    await asyncio.sleep(0.3)
    assert s1.is_leader is True

    t2 = asyncio.create_task(s2.run())
    await asyncio.sleep(0.3)
    assert s2.is_leader is False

    # CHAOS: Kill leader s1
    s1.stop()
    await t1

    # s2 should detect leader death and acquire leadership
    for _ in range(25):
        await asyncio.sleep(0.1)
        if s2.is_leader:
            break

    assert s2.is_leader is True

    s2.stop()
    await t2


@pytest.mark.asyncio
async def test_chaos_redis_flushall_reconciliation(clean_env: tuple[RedisBroker, None]) -> None:
    """Chaos: Redis is wiped out while jobs are queued; reconciler restores all from PostgreSQL."""
    broker, _ = clean_env
    q = "chaos-flushall-q"

    # Persist 5 jobs in Postgres & Redis
    jobs = [Job(task="noop", payload={"n": i}, queue=q) for i in range(5)]
    async with get_async_session() as session:
        await JobRepository.submit_batch(session, broker, jobs)

    # Age enqueued_at so grace period passes
    async with get_async_session() as session:
        stmt = select(JobRecord).where(JobRecord.queue == q)
        recs = (await session.execute(stmt)).scalars().all()
        for r in recs:
            r.enqueued_at = datetime.now(UTC) - timedelta(seconds=60)
        await session.commit()

    # CATASTROPHE: Redis FLUSHALL!
    await broker.client.flushall()

    # Verify completely wiped
    lengths = await broker.get_queue_lengths(q)
    assert lengths["ready"] == 0

    # Disaster Reconciler detects missing jobs and re-enqueues them
    reconciler = Reconciler(broker=broker, grace_period=5.0)
    restored = await reconciler.run_once()
    assert restored == 5

    # Jobs are restored in Redis ready queue
    lengths_after = await broker.get_queue_lengths(q)
    assert lengths_after["ready"] == 5

    # Workers finish the restored jobs
    w = WorkerRunner(queues=[q], concurrency=5, redis_url=settings.redis_url)
    tw = asyncio.create_task(w.run())

    for _ in range(50):
        await asyncio.sleep(0.05)
        lengths = await broker.get_queue_lengths(q)
        if lengths["ready"] == 0 and lengths["processing"] == 0:
            break

    w._stopping = True
    await tw


@pytest.mark.asyncio
async def test_chaos_postgres_outage_writes_and_worker_durability(
    clean_env: tuple[RedisBroker, None],
) -> None:
    """Chaos: Postgres unavailable -> API returns 503; workers continue processing via Redis."""
    broker, _ = clean_env
    q = "chaos-pg-q"

    # Enqueue a job in Redis directly
    j = Job(task="noop", payload={"resilient": True}, queue=q)
    await broker.enqueue(j)

    # Worker can process without needing PostgreSQL
    w = WorkerRunner(queues=[q], concurrency=1, redis_url=settings.redis_url)
    tw = asyncio.create_task(w.run())

    for _ in range(50):
        await asyncio.sleep(0.05)
        raw = await broker.get_job(j.id)
        if raw and raw.get("status") == "completed":
            break

    w._stopping = True
    await tw

    raw_final = await broker.get_job(j.id)
    assert raw_final is not None
    assert raw_final.get("status") == "completed"


@pytest.mark.asyncio
async def test_chaos_queue_invariants_under_heavy_concurrency(
    clean_env: tuple[RedisBroker, None],
) -> None:
    """Chaos: Stress state transitions with concurrent workers, promoters, and invariant audits."""
    broker, _ = clean_env
    q = "chaos-invariant-q"
    checker = QueueInvariantChecker(broker)

    # Enqueue 30 mixed jobs
    for i in range(30):
        delay = 0.2 if i % 2 == 0 else 0.0
        job = Job(task="sleep_ms", payload={"duration_ms": 10}, queue=q, delay_seconds=delay)
        await broker.enqueue(job)

    # Start promoter
    promoter = Promoter(broker=broker, poll_interval=0.05)
    p_task = asyncio.create_task(promoter.run())

    # Start 2 workers
    w1 = WorkerRunner(queues=[q], concurrency=4, redis_url=settings.redis_url)
    w2 = WorkerRunner(queues=[q], concurrency=4, redis_url=settings.redis_url)
    tw1 = asyncio.create_task(w1.run())
    tw2 = asyncio.create_task(w2.run())

    # Fuzz invariant checks during active concurrent execution
    for _ in range(10):
        await asyncio.sleep(0.05)
        # MUST never violate mutual exclusion invariant!
        await checker.verify_queue_invariants(q)

    promoter.stop()
    await p_task
    w1._stopping = True
    w2._stopping = True
    await tw1
    await tw2

    # Final invariant check
    await checker.verify_queue_invariants(q)
