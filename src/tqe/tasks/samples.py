"""Sample tasks for demonstrations, benchmarks, and tests."""

import asyncio
import hashlib
import random
from typing import Any

from tqe.worker.registry import task
from tqe.worker.retry import NonRetryableError


@task(name="noop", max_attempts=3, timeout_seconds=5.0)
async def noop(payload: dict[str, Any]) -> dict[str, Any]:
    """No-op task that completes instantly."""
    return {"status": "ok"}


@task(name="sleep_ms", max_attempts=3, timeout_seconds=30.0)
async def sleep_ms(payload: dict[str, Any]) -> dict[str, Any]:
    """Sleeps for duration_ms milliseconds."""
    duration_ms = payload.get("duration_ms", 50)
    await asyncio.sleep(duration_ms / 1000.0)
    return {"slept_ms": duration_ms}


@task(name="flaky", max_attempts=5, timeout_seconds=10.0, base_backoff_ms=20, max_backoff_ms=200)
async def flaky(payload: dict[str, Any]) -> dict[str, Any]:
    """Simulates transient failure with probability p (default 0.1)."""
    p = float(payload.get("p", 0.1))
    if random.random() < p:
        raise RuntimeError("Injected transient failure in flaky task")
    return {"status": "flaky_succeeded"}


@task(
    name="always_fail",
    max_attempts=3,
    timeout_seconds=5.0,
    base_backoff_ms=10,
    max_backoff_ms=50,
)
async def always_fail(payload: dict[str, Any]) -> dict[str, Any]:
    """Poison-pill task that always fails and ends in DLQ."""
    raise RuntimeError("Intentional permanent failure")


def _run_cpu_hash(rounds: int) -> str:
    """CPU-bound hashing executed in process pool."""
    data = b"benchmark-seed-data"
    for _ in range(rounds):
        data = hashlib.sha256(data).digest()
    return data.hex()


@task(name="cpu_hash", max_attempts=3, timeout_seconds=30.0, cpu_bound=True)
def cpu_hash(payload: dict[str, Any]) -> dict[str, Any]:
    """Runs CPU-bound hashing workload."""
    rounds = int(payload.get("rounds", 50000))
    digest = _run_cpu_hash(rounds)
    return {"digest": digest, "rounds": rounds}


@task(name="send_email_sim", max_attempts=4, timeout_seconds=10.0, base_backoff_ms=100)
async def send_email_sim(payload: dict[str, Any]) -> dict[str, Any]:
    """Simulates sending an external email with network latency."""
    to = payload.get("to", "user@example.com")
    await asyncio.sleep(0.02)
    if payload.get("invalid_address"):
        raise NonRetryableError(f"Invalid email address: {to}")
    return {"delivered": True, "to": to}
