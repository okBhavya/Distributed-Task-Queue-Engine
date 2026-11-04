"""Invariant checker for TQE queues.

Invariant rule:
A job is in exactly one of ready / delayed / processing / dlq / terminal at any time.
For active jobs, it must be present in exactly one ZSET and its hash status must match.
For terminal jobs (completed or cancelled), it must be present in zero active ZSETs.
"""

from typing import Any

import redis.asyncio as aioredis

from tqe.broker.keys import delayed_key, dlq_key, job_key, processing_key, ready_key


class InvariantViolation(Exception):
    """Raised when queue invariant is broken."""


async def check_job_invariant(
    client: aioredis.Redis,
    queue: str,
    job_id: str,
) -> dict[str, Any]:
    """Validates invariant for a single job.

    Returns the location and status if valid, raises InvariantViolation otherwise.
    """
    pipe = client.pipeline()
    pipe.zscore(ready_key(queue), job_id)
    pipe.zscore(delayed_key(queue), job_id)
    pipe.zscore(processing_key(queue), job_id)
    pipe.zscore(dlq_key(queue), job_id)
    pipe.hgetall(job_key(job_id))
    r_score, d_score, p_score, dlq_score, raw_hash = await pipe.execute()

    in_ready = r_score is not None
    in_delayed = d_score is not None
    in_processing = p_score is not None
    in_dlq = dlq_score is not None

    locations = []
    if in_ready:
        locations.append("ready")
    if in_delayed:
        locations.append("delayed")
    if in_processing:
        locations.append("processing")
    if in_dlq:
        locations.append("dlq")

    total_locations = len(locations)
    status_raw = raw_hash.get("status") if raw_hash else None
    if status_raw is None and raw_hash:
        status_raw = raw_hash.get(b"status")
    status = status_raw.decode() if isinstance(status_raw, bytes) else status_raw

    if total_locations > 1:
        raise InvariantViolation(
            f"Job {job_id} is in multiple active sets simultaneously: {locations}"
        )

    if total_locations == 1:
        loc = locations[0]
        if loc in ("ready", "delayed") and status != "queued":
            raise InvariantViolation(
                f"Job {job_id} in {loc} but hash status is '{status}' (expected 'queued')"
            )
        if loc == "processing" and status != "running":
            raise InvariantViolation(
                f"Job {job_id} in processing but hash status is '{status}' (expected 'running')"
            )
        if loc == "dlq" and status != "dead_letter":
            raise InvariantViolation(
                f"Job {job_id} in dlq but hash status is '{status}' (expected 'dead_letter')"
            )
        return {"job_id": job_id, "location": loc, "status": status}

    # total_locations == 0: Must be terminal or non-existent
    if status in ("completed", "cancelled"):
        return {"job_id": job_id, "location": "terminal", "status": status}

    if not raw_hash:
        return {"job_id": job_id, "location": "expired", "status": None}

    raise InvariantViolation(
        f"Job {job_id} is in no active set but has non-terminal status '{status}'"
    )


SNAPSHOT_LUA = """
return {
    redis.call('ZRANGE', KEYS[1], 0, -1),
    redis.call('ZRANGE', KEYS[2], 0, -1),
    redis.call('ZRANGE', KEYS[3], 0, -1),
    redis.call('ZRANGE', KEYS[4], 0, -1)
}
"""


async def check_all_invariants(
    client: aioredis.Redis,
    queue: str,
) -> None:
    """Atomically scans all jobs in a queue's active sets and verifies mutual exclusion."""
    keys = [
        ready_key(queue),
        delayed_key(queue),
        processing_key(queue),
        dlq_key(queue),
    ]
    raw_sets = await client.eval(SNAPSHOT_LUA, 4, *keys)
    ready_ids = {m.decode() if isinstance(m, bytes) else m for m in raw_sets[0]}
    delayed_ids = {m.decode() if isinstance(m, bytes) else m for m in raw_sets[1]}
    processing_ids = {m.decode() if isinstance(m, bytes) else m for m in raw_sets[2]}
    dlq_ids = {m.decode() if isinstance(m, bytes) else m for m in raw_sets[3]}

    # Pairwise intersection checks
    if ready_delayed := ready_ids & delayed_ids:
        raise InvariantViolation(f"Overlap between ready and delayed: {ready_delayed}")
    if ready_proc := ready_ids & processing_ids:
        raise InvariantViolation(f"Overlap between ready and processing: {ready_proc}")
    if ready_dlq := ready_ids & dlq_ids:
        raise InvariantViolation(f"Overlap between ready and dlq: {ready_dlq}")
    if delayed_proc := delayed_ids & processing_ids:
        raise InvariantViolation(f"Overlap between delayed and processing: {delayed_proc}")
    if delayed_dlq := delayed_ids & dlq_ids:
        raise InvariantViolation(f"Overlap between delayed and dlq: {delayed_dlq}")
    if proc_dlq := processing_ids & dlq_ids:
        raise InvariantViolation(f"Overlap between processing and dlq: {proc_dlq}")


class QueueInvariantChecker:
    """Convenience helper for auditing queue state invariants."""

    def __init__(self, broker: Any) -> None:
        self.broker = broker

    async def verify_queue_invariants(self, queue: str) -> None:
        """Verify mutual exclusion across all active sets in queue."""
        await check_all_invariants(self.broker.client, queue)

    async def verify_job(self, queue: str, job_id: str) -> dict[str, Any]:
        """Verify invariant for a single job."""
        return await check_job_invariant(self.broker.client, queue, job_id)
