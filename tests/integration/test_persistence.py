import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import delete, select

from tqe.broker.keys import events_stream_key
from tqe.broker.redis_broker import RedisBroker
from tqe.config import settings
from tqe.models import Job
from tqe.persistence.db import get_async_session, reset_engine
from tqe.persistence.persister import PersisterProcess
from tqe.persistence.repository import JobRepository
from tqe.persistence.tables import JobEventRecord, JobRecord
from tqe.scheduler.reconciler import Reconciler
from tqe.worker.runner import WorkerRunner


@pytest.fixture
async def broker_and_db() -> AsyncIterator[tuple[RedisBroker, None]]:
    await reset_engine()
    b = RedisBroker(settings.redis_url)
    await b.client.flushdb()

    # Clear Postgres tables
    async with get_async_session() as session:
        await session.execute(delete(JobEventRecord))
        await session.execute(delete(JobRecord))
        await session.commit()

    yield b, None

    await b.client.flushdb()
    await b.close()
    await reset_engine()


@pytest.mark.asyncio
async def test_submit_and_idempotency_dedup(broker_and_db: tuple[RedisBroker, None]) -> None:
    broker, _ = broker_and_db
    job1 = Job(
        task="noop",
        payload={"arg": 1},
        queue="default",
        idempotency_key="unique-key-abc",
    )

    async with get_async_session() as session:
        j1, created1 = await JobRepository.submit_job(session, broker, job1)
        assert created1 is True
        assert j1.id == job1.id

    # Second submit with same idempotency key
    job2 = Job(
        task="noop",
        payload={"arg": 2},
        queue="default",
        idempotency_key="unique-key-abc",
    )
    async with get_async_session() as session:
        j2, created2 = await JobRepository.submit_job(session, broker, job2)
        assert created2 is False
        assert j2.id == job1.id

    # Verify exactly 1 row in Postgres
    async with get_async_session() as session:
        stmt = select(JobRecord)
        rows = (await session.execute(stmt)).scalars().all()
        assert len(rows) == 1
        assert rows[0].id == job1.id


@pytest.mark.asyncio
async def test_batch_submit(broker_and_db: tuple[RedisBroker, None]) -> None:
    broker, _ = broker_and_db
    jobs = [Job(task="noop", payload={"i": i}, queue="batch-q") for i in range(10)]

    async with get_async_session() as session:
        submitted = await JobRepository.submit_batch(session, broker, jobs)
        assert len(submitted) == 10

    async with get_async_session() as session:
        stmt = select(JobRecord).where(JobRecord.queue == "batch-q")
        rows = (await session.execute(stmt)).scalars().all()
        assert len(rows) == 10

    lengths = await broker.get_queue_lengths("batch-q")
    assert lengths["ready"] == 10


@pytest.mark.asyncio
async def test_persister_consumes_and_updates_postgres(
    broker_and_db: tuple[RedisBroker, None],
) -> None:
    broker, _ = broker_and_db
    job = Job(task="noop", payload={"test": True}, queue="persister-q")

    async with get_async_session() as session:
        await JobRepository.submit_job(session, broker, job)

    # Claim and Ack in Redis
    claimed = await broker.claim("persister-q", "worker-p", count=1)
    assert len(claimed) == 1
    assert claimed[0].lease_token is not None
    await broker.ack(
        claimed[0].id, "persister-q", "worker-p", claimed[0].lease_token, result={"success": 1}
    )

    # Run Persister
    persister = PersisterProcess(redis_url=settings.redis_url)
    await persister._setup_stream_group()
    processed = await persister.process_batch()
    assert processed >= 2  # enqueued, claimed, completed

    # Query Postgres
    async with get_async_session() as session:
        stmt = select(JobRecord).where(JobRecord.id == job.id)
        rec = (await session.execute(stmt)).scalar_one_or_none()
        assert rec is not None
        assert rec.status == "completed"
        assert rec.result == {"success": 1}

        timeline = await JobRepository.get_job_timeline(session, job.id)
        event_types = [e["event_type"] for e in timeline]
        assert "enqueued" in event_types
        assert "claimed" in event_types
        assert "completed" in event_types

    await persister.broker.close()


@pytest.mark.asyncio
async def test_out_of_order_and_duplicate_events_are_harmless(
    broker_and_db: tuple[RedisBroker, None],
) -> None:
    broker, _ = broker_and_db
    job = Job(task="noop", queue="default")

    async with get_async_session() as session:
        await JobRepository.submit_job(session, broker, job)

    persister = PersisterProcess(redis_url=settings.redis_url)
    await persister._setup_stream_group()

    stream = events_stream_key()

    # Emit a newer event (version 3: completed)
    now_ms = int(datetime.now(UTC).timestamp() * 1000)
    await broker.client.xadd(
        stream,
        {
            "event_id": f"{job.id}:v3",
            "job_id": job.id,
            "event_type": "completed",
            "version": "3",
            "timestamp": str(now_ms),
            "result": '{"done": true}',
        },
    )
    await persister.process_batch()

    async with get_async_session() as session:
        stmt = select(JobRecord).where(JobRecord.id == job.id)
        rec = (await session.execute(stmt)).scalar_one()
        assert rec.status == "completed"
        assert rec.version == 3

    # Now emit an out-of-order older event (version 2: running)
    await broker.client.xadd(
        stream,
        {
            "event_id": f"{job.id}:v2",
            "job_id": job.id,
            "event_type": "claimed",
            "version": "2",
            "worker_id": "late-worker",
            "timestamp": str(now_ms - 1000),
        },
    )
    # Also emit exact duplicate event of v3
    await broker.client.xadd(
        stream,
        {
            "event_id": f"{job.id}:v3",
            "job_id": job.id,
            "event_type": "completed",
            "version": "3",
            "timestamp": str(now_ms),
        },
    )
    await persister.process_batch()

    # Status must NOT have reverted to running; must stay completed at version 3
    async with get_async_session() as session:
        stmt = select(JobRecord).where(JobRecord.id == job.id)
        rec = (await session.execute(stmt)).scalar_one()
        assert rec.status == "completed"
        assert rec.version == 3

    await persister.broker.close()


@pytest.mark.asyncio
async def test_flush_redis_every_job_still_completes(
    broker_and_db: tuple[RedisBroker, None],
) -> None:
    """Disaster recovery test: Flush Redis with pending jobs;
    reconciler restores them, workers finish them."""
    broker, _ = broker_and_db
    q = "disaster-recovery-q"

    # Submit 5 jobs to Postgres & Redis
    job_ids = []
    for i in range(5):
        j = Job(task="noop", payload={"i": i}, queue=q)
        async with get_async_session() as session:
            await JobRepository.submit_job(session, broker, j)
        job_ids.append(j.id)

    # Simulate aged enqueued_at in Postgres so reconciler grace period passes immediately
    async with get_async_session() as session:
        stmt = select(JobRecord).where(JobRecord.id.in_(job_ids))
        recs = (await session.execute(stmt)).scalars().all()
        for r in recs:
            r.enqueued_at = datetime.now(UTC) - timedelta(seconds=60)
        await session.commit()

    # DISASTER: Redis FLUSHALL! All Redis queues and hashes wiped out
    await broker.client.flushall()

    # Verify Redis is completely empty
    lengths = await broker.get_queue_lengths(q)
    assert lengths["ready"] == 0
    assert await broker.get_job(job_ids[0]) is None

    # Reconciler runs: detects missing jobs and re-enqueues them
    reconciler = Reconciler(broker=broker, grace_period=10.0)
    restored = await reconciler.run_once()
    assert restored == 5

    # Verify jobs are back in Redis ready queue!
    lengths = await broker.get_queue_lengths(q)
    assert lengths["ready"] == 5

    # Start worker to process restored jobs
    runner = WorkerRunner(queues=[q], concurrency=2, redis_url=settings.redis_url)
    runner_task = asyncio.create_task(runner.run())

    # Wait for completion in Redis
    for _ in range(50):
        await asyncio.sleep(0.05)
        all_done = True
        for jid in job_ids:
            raw = await broker.get_job(jid)
            if not raw or raw.get("status") != "completed":
                all_done = False
                break
        if all_done:
            break

    runner._stopping = True
    await runner_task

    # Persister persists completed state to Postgres
    persister = PersisterProcess(redis_url=settings.redis_url)
    await persister._setup_stream_group()
    await persister.process_batch()

    # Verify in Postgres: EVERY single job completed!
    async with get_async_session() as session:
        stmt = select(JobRecord).where(JobRecord.id.in_(job_ids))
        recs = (await session.execute(stmt)).scalars().all()
        assert len(recs) == 5
        for r in recs:
            assert r.status == "completed"

    await persister.broker.close()
