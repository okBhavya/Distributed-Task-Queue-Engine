import asyncio
from collections.abc import AsyncIterator

import pytest

from tqe.broker.redis_broker import RedisBroker
from tqe.config import settings
from tqe.models import Job
from tqe.scheduler.leader import SchedulerProcess
from tqe.scheduler.metrics_collector import MetricsCollector, calculate_percentile


@pytest.fixture
async def broker() -> AsyncIterator[RedisBroker]:
    b = RedisBroker(settings.redis_url)
    await b.client.flushdb()
    yield b
    await b.client.flushdb()
    await b.close()


@pytest.mark.asyncio
async def test_scheduler_leader_failover(broker: RedisBroker) -> None:
    sched1 = SchedulerProcess(
        redis_url=settings.redis_url, lock_ttl=2.0, poll_interval=0.1, instance_id="s1"
    )
    sched2 = SchedulerProcess(
        redis_url=settings.redis_url, lock_ttl=2.0, poll_interval=0.1, instance_id="s2"
    )

    task1 = asyncio.create_task(sched1.run())
    task2 = asyncio.create_task(sched2.run())

    # Wait for leader election
    for _ in range(30):
        await asyncio.sleep(0.05)
        if sched1.is_leader or sched2.is_leader:
            break

    # Exactly one should be leader
    assert (sched1.is_leader and not sched2.is_leader) or (
        sched2.is_leader and not sched1.is_leader
    )

    leader = sched1 if sched1.is_leader else sched2
    standby = sched2 if sched1.is_leader else sched1

    # Kill current leader
    leader.stop()
    await (task1 if leader == sched1 else task2)

    # Standby must seamlessly take over leadership
    for _ in range(40):
        await asyncio.sleep(0.05)
        if standby.is_leader:
            break

    assert standby.is_leader is True

    standby.stop()
    await (task2 if standby == sched2 else task1)


@pytest.mark.asyncio
async def test_scheduler_promotes_delayed_jobs(broker: RedisBroker) -> None:
    q = "sched-delayed"
    job = Job(task="noop", queue=q, delay_seconds=0.05)
    await broker.enqueue(job)

    sched = SchedulerProcess(
        redis_url=settings.redis_url, lock_ttl=2.0, poll_interval=0.05, instance_id="s-prom"
    )
    sched_task = asyncio.create_task(sched.run())

    # Wait for automatic promotion
    for _ in range(40):
        await asyncio.sleep(0.05)
        lengths = await broker.get_queue_lengths(q)
        if lengths["ready"] == 1:
            break

    sched.stop()
    await sched_task

    lengths = await broker.get_queue_lengths(q)
    assert lengths["ready"] == 1
    assert lengths["delayed"] == 0


@pytest.mark.asyncio
async def test_scheduler_reaper_run_once(broker: RedisBroker) -> None:
    q = "sched-reap"
    job = Job(task="noop", queue=q, max_attempts=2)
    await broker.enqueue(job)
    claimed = await broker.claim(q, worker_id="dead-w", count=1, lease_duration_ms=50)
    assert len(claimed) == 1

    await asyncio.sleep(0.08)

    sched = SchedulerProcess(redis_url=settings.redis_url)
    reaped = await sched.reaper.run_once()
    assert reaped == 1
    await sched.broker.close()


@pytest.mark.asyncio
async def test_metrics_collector_and_percentiles(broker: RedisBroker) -> None:
    collector = MetricsCollector(broker)

    # Test percentile calculation on known histogram
    buckets = [("<5ms", 5.0), ("<10ms", 10.0), ("<50ms", 50.0), (">=50ms", 100.0)]
    hist = {"<5ms": 50, "<10ms": 45, "<50ms": 5, ">=50ms": 0}

    p50 = calculate_percentile(hist, buckets, 0.50)
    p95 = calculate_percentile(hist, buckets, 0.95)
    assert p50 <= 5.0
    assert 5.0 < p95 <= 10.0

    # Test snapshot generation
    snapshot = await collector.get_snapshot(cache_ttl_ms=100)
    assert "generated_at" in snapshot
    assert "total_queued" in snapshot
    assert "active_workers" in snapshot
    assert "metrics" in snapshot
