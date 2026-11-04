import asyncio
import random
from collections.abc import AsyncIterator

import pytest

from tqe.broker.invariant import check_all_invariants, check_job_invariant
from tqe.broker.redis_broker import RedisBroker
from tqe.config import settings
from tqe.models import Job, JobStatus


@pytest.fixture
async def broker() -> AsyncIterator[RedisBroker]:
    b = RedisBroker(settings.redis_url)
    await b.client.flushdb()
    yield b
    await b.client.flushdb()
    await b.close()


@pytest.mark.asyncio
async def test_enqueue_and_claim_basic(broker: RedisBroker) -> None:
    job = Job(task="test.task", payload={"x": 1}, queue="default", priority=3)
    ok = await broker.enqueue(job)
    assert ok is True

    await check_job_invariant(broker.client, "default", job.id)
    await check_all_invariants(broker.client, "default")

    claimed = await broker.claim(queue="default", worker_id="worker-1", count=1)
    assert len(claimed) == 1
    c = claimed[0]
    assert c.id == job.id
    assert c.attempts == 1
    assert c.lease_token is not None
    assert c.status == JobStatus.RUNNING

    await check_job_invariant(broker.client, "default", job.id)
    await check_all_invariants(broker.client, "default")


@pytest.mark.asyncio
async def test_priority_and_fifo_order(broker: RedisBroker) -> None:
    q = "priority-test"
    j_p5 = Job(task="p5", queue=q, priority=5)
    j_p2_early = Job(task="p2_early", queue=q, priority=2)
    j_p8 = Job(task="p8", queue=q, priority=8)
    j_p2_late = Job(task="p2_late", queue=q, priority=2)
    j_p0 = Job(task="p0", queue=q, priority=0)

    for j in [j_p5, j_p2_early, j_p8]:
        await broker.enqueue(j)
    await asyncio.sleep(0.01)
    await broker.enqueue(j_p2_late)
    await broker.enqueue(j_p0)

    claimed = await broker.claim(queue=q, worker_id="w1", count=10)
    assert [j.task for j in claimed] == ["p0", "p2_early", "p2_late", "p5", "p8"]


@pytest.mark.asyncio
async def test_ack_success_and_stale_lease(broker: RedisBroker) -> None:
    job = Job(task="t", queue="default")
    await broker.enqueue(job)
    claimed = await broker.claim("default", "w1", 1)
    c = claimed[0]
    assert c.lease_token is not None

    # Stale lease ack
    ok, msg = await broker.ack(c.id, "default", "w1", "bad-token", result={"ok": 1})
    assert ok is False
    assert msg == "STALE_LEASE"
    await check_job_invariant(broker.client, "default", c.id)

    # Valid ack
    ok, msg = await broker.ack(c.id, "default", "w1", c.lease_token, result={"done": True})
    assert ok is True
    assert msg == "OK"

    # Terminal invariant: not in any active set
    res = await check_job_invariant(broker.client, "default", c.id)
    assert res["location"] == "terminal"
    assert res["status"] == "completed"


@pytest.mark.asyncio
async def test_nack_retry_then_dlq_boundary(broker: RedisBroker) -> None:
    job = Job(task="flaky", queue="default", max_attempts=2)
    await broker.enqueue(job)

    # Attempt 1: retry
    claimed = await broker.claim("default", "w1", 1)
    c1 = claimed[0]
    assert c1.attempts == 1
    assert c1.lease_token is not None

    ok, outcome = await broker.nack(
        c1.id, "default", "w1", c1.lease_token, error="err1", backoff_ms=0
    )
    assert ok is True
    assert outcome == "RETRY"
    await check_job_invariant(broker.client, "default", job.id)

    # Attempt 2: dead-letter
    claimed2 = await broker.claim("default", "w1", 1)
    c2 = claimed2[0]
    assert c2.attempts == 2
    assert c2.lease_token is not None

    ok, outcome = await broker.nack(
        c2.id, "default", "w1", c2.lease_token, error="err2", backoff_ms=0
    )
    assert ok is True
    assert outcome == "DEAD_LETTER"

    res = await check_job_invariant(broker.client, "default", job.id)
    assert res["location"] == "dlq"
    assert res["status"] == "dead_letter"


@pytest.mark.asyncio
async def test_nack_non_retryable(broker: RedisBroker) -> None:
    job = Job(task="crash", queue="default", max_attempts=5)
    await broker.enqueue(job)
    claimed = await broker.claim("default", "w1", 1)
    c = claimed[0]
    assert c.lease_token is not None

    ok, outcome = await broker.nack(
        c.id, "default", "w1", c.lease_token, error="fatal", non_retryable=True
    )
    assert ok is True
    assert outcome == "DEAD_LETTER"

    res = await check_job_invariant(broker.client, "default", job.id)
    assert res["location"] == "dlq"


@pytest.mark.asyncio
async def test_extend_lease_and_cancellation(broker: RedisBroker) -> None:
    job = Job(task="long", queue="default")
    await broker.enqueue(job)
    claimed = await broker.claim("default", "w1", 1, lease_duration_ms=1000)
    c = claimed[0]
    assert c.lease_token is not None
    token: str = c.lease_token

    # Normal extension
    statuses = await broker.extend_lease("default", "w1", [(c.id, token)], lease_duration_ms=2000)
    assert statuses == ["OK"]

    # Request cancellation
    await broker.cancel(c.id, "default")
    statuses = await broker.extend_lease("default", "w1", [(c.id, token)], lease_duration_ms=2000)
    assert statuses == ["CANCEL_REQUESTED"]

    # Lost lease extension
    statuses = await broker.extend_lease("default", "w1", [(c.id, "bogus")], lease_duration_ms=2000)
    assert statuses == ["LOST_LEASE"]


@pytest.mark.asyncio
async def test_release_preserves_attempt(broker: RedisBroker) -> None:
    job = Job(task="graceful", queue="default")
    await broker.enqueue(job)
    claimed = await broker.claim("default", "w1", 1)
    c = claimed[0]
    assert c.attempts == 1
    assert c.lease_token is not None

    ok, msg = await broker.release(c.id, "default", "w1", c.lease_token)
    assert ok is True

    # Re-claimed job should have attempts rolled back to 0 -> then claimed as 1
    reclaimed = await broker.claim("default", "w2", 1)
    assert len(reclaimed) == 1
    assert reclaimed[0].attempts == 1


@pytest.mark.asyncio
async def test_promote_due(broker: RedisBroker) -> None:
    job = Job(task="delayed", queue="default", delay_seconds=0.05)
    await broker.enqueue(job)

    # Immediately: in delayed, 0 in ready
    claimed = await broker.claim("default", "w1", 1)
    assert len(claimed) == 0

    await asyncio.sleep(0.08)
    promoted = await broker.promote_due("default")
    assert promoted == 1

    claimed2 = await broker.claim("default", "w1", 1)
    assert len(claimed2) == 1
    assert claimed2[0].id == job.id


@pytest.mark.asyncio
async def test_reap_expired(broker: RedisBroker) -> None:
    job = Job(task="die", queue="default", max_attempts=2)
    await broker.enqueue(job)
    claimed = await broker.claim("default", "w1", 1, lease_duration_ms=20)
    c = claimed[0]

    await asyncio.sleep(0.05)
    reaped = await broker.reap_expired("default", grace_ms=0)
    assert reaped == 1

    # Should be back in ready since max_attempts=2 and only 1 attempt spent
    res = await check_job_invariant(broker.client, "default", c.id)
    assert res["location"] == "ready"


@pytest.mark.asyncio
async def test_requeue_from_dlq(broker: RedisBroker) -> None:
    job = Job(task="fail", queue="default", max_attempts=1)
    await broker.enqueue(job)
    claimed = await broker.claim("default", "w1", 1)
    tok = claimed[0].lease_token
    assert tok is not None
    await broker.nack(claimed[0].id, "default", "w1", tok, error="oops")

    # Requeue from DLQ
    ok, msg = await broker.requeue_dlq(job.id, "default", reset_attempts=True)
    assert ok is True
    res = await check_job_invariant(broker.client, "default", job.id)
    assert res["location"] == "ready"

    claimed_again = await broker.claim("default", "w1", 1)
    assert claimed_again[0].attempts == 1


@pytest.mark.asyncio
async def test_worker_registration_and_queue_lengths(broker: RedisBroker) -> None:
    job = Job(task="len_test", queue="stats_q")
    await broker.enqueue(job)

    lengths = await broker.get_queue_lengths("stats_q")
    assert lengths["ready"] == 1
    assert lengths["delayed"] == 0
    assert lengths["processing"] == 0
    assert lengths["dlq"] == 0

    queues = await broker.list_queues()
    assert "stats_q" in queues

    await broker.register_worker("w-101", {"host": "localhost", "concurrency": 20}, ttl=5)
    workers = await broker.list_workers()
    assert len(workers) == 1
    assert workers[0]["host"] == "localhost"

    # Test script reloading on NOSCRIPT (e.g. after Redis SCRIPT FLUSH)
    await broker.client.script_flush()
    job2 = Job(task="after_flush", queue="stats_q")
    ok = await broker.enqueue(job2)
    assert ok is True


@pytest.mark.asyncio
async def test_randomized_stateful_invariant(broker: RedisBroker) -> None:
    """Randomized stateful test firing operations and validating the invariant after every step."""
    random.seed(42)
    q = "randomized"
    job_ids: list[str] = []
    active_leases: dict[str, str] = {}  # job_id -> lease_token

    for step in range(60):
        action = random.choice(
            ["enqueue", "claim", "ack", "nack", "extend", "release", "promote", "reap", "cancel"]
        )

        if action == "enqueue" or not job_ids:
            j = Job(task=f"task_{step}", queue=q, priority=random.randint(0, 9), max_attempts=3)
            await broker.enqueue(j)
            job_ids.append(j.id)

        elif action == "claim":
            claimed = await broker.claim(q, worker_id="rand_w", count=random.randint(1, 3))
            for c in claimed:
                if c.lease_token is not None:
                    active_leases[c.id] = c.lease_token

        elif action == "ack" and active_leases:
            jid = random.choice(list(active_leases.keys()))
            token = active_leases.pop(jid)
            await broker.ack(jid, q, "rand_w", token, result={"done": True})

        elif action == "nack" and active_leases:
            jid = random.choice(list(active_leases.keys()))
            token = active_leases.pop(jid)
            await broker.nack(
                jid, q, "rand_w", token, error="rand_err", backoff_ms=random.choice([0, 50])
            )

        elif action == "extend" and active_leases:
            pairs = list(active_leases.items())[:2]
            await broker.extend_lease(q, "rand_w", pairs, lease_duration_ms=5000)

        elif action == "release" and active_leases:
            jid = random.choice(list(active_leases.keys()))
            token = active_leases.pop(jid)
            await broker.release(jid, q, "rand_w", token)

        elif action == "promote":
            await broker.promote_due(q)

        elif action == "reap":
            await broker.reap_expired(q, grace_ms=0)

        elif action == "cancel" and job_ids:
            jid = random.choice(job_ids)
            await broker.cancel(jid, q)

        # Invariant must hold for all jobs and across all sets after every step!
        await check_all_invariants(broker.client, q)
        for jid in job_ids:
            await check_job_invariant(broker.client, q, jid)
