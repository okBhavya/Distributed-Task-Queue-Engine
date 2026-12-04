import json
from pathlib import Path
from typing import Any

import redis.asyncio as aioredis
from redis.exceptions import NoScriptError

from tqe.broker.keys import (
    delayed_key,
    dlq_key,
    events_stream_key,
    job_key,
    processing_key,
    queues_set_key,
    ready_key,
    worker_key,
    workers_set_key,
)
from tqe.config import settings
from tqe.models import Job, JobStatus

LUA_DIR = Path(__file__).parent / "lua"


class RedisBroker:
    """High-performance Redis client with Lua-based atomic queue operations."""

    def __init__(self, redis_url: str) -> None:
        self.redis_url = redis_url
        self.client: aioredis.Redis = aioredis.from_url(
            redis_url,
            decode_responses=True,
            socket_timeout=settings.redis_socket_timeout,
            socket_connect_timeout=settings.redis_socket_connect_timeout,
            max_connections=settings.redis_max_connections,
        )
        self._sha_cache: dict[str, str] = {}
        self._script_sources: dict[str, str] = {}
        self._load_script_sources()

    def _load_script_sources(self) -> None:
        """Reads all .lua files in the lua directory into memory."""
        for lua_file in LUA_DIR.glob("*.lua"):
            name = lua_file.stem
            self._script_sources[name] = lua_file.read_text(encoding="utf-8")

    async def _execute_script(self, name: str, keys: list[str], args: list[Any]) -> Any:
        """Executes a cached Lua script with automatic reloading on NOSCRIPT error."""
        sha = self._sha_cache.get(name)
        if not sha:
            src = self._script_sources[name]
            sha = await self.client.script_load(src)
            self._sha_cache[name] = sha

        try:
            return await self.client.evalsha(sha, len(keys), *keys, *args)
        except NoScriptError:
            src = self._script_sources[name]
            sha = await self.client.script_load(src)
            self._sha_cache[name] = sha
            return await self.client.evalsha(sha, len(keys), *keys, *args)

    async def enqueue(self, job: Job) -> bool:
        """Atomically enqueues a job into ready or delayed queue."""
        keys = [
            ready_key(job.queue),
            delayed_key(job.queue),
            dlq_key(job.queue),
            processing_key(job.queue),
            job_key(job.id),
            events_stream_key(),
            queues_set_key(),
        ]
        run_at_ms = int(job.run_at.timestamp() * 1000) if job.run_at else 0
        args = [
            job.id,
            job.queue,
            job.priority,
            job.max_attempts,
            job.timeout_seconds,
            job.delay_seconds,
            run_at_ms,
            json.dumps(job.payload),
            job.task,
            job.version,
        ]
        res = await self._execute_script("enqueue", keys, args)
        return bool(res and res[0] == 1)

    async def claim(
        self,
        queue: str,
        worker_id: str,
        count: int = 1,
        lease_duration_ms: int = 10000,
    ) -> list[Job]:
        """Atomically claims up to count jobs for worker_id with a fenced lease."""
        keys = [
            ready_key(queue),
            processing_key(queue),
            events_stream_key(),
        ]
        args = [worker_id, count, lease_duration_ms]
        raw_items = await self._execute_script("claim", keys, args)
        if not raw_items:
            return []

        claimed_jobs: list[Job] = []
        for item in raw_items:
            # item: [id, task, payload_json, queue, priority,
            #        max_attempts, timeout_sec, attempts, lease_token, version]
            payload = json.loads(item[2]) if isinstance(item[2], str) else item[2]
            job = Job(
                id=item[0],
                task=item[1],
                payload=payload,
                queue=item[3],
                priority=int(item[4]),
                max_attempts=int(item[5]),
                timeout_seconds=float(item[6]),
                attempts=int(item[7]),
                lease_token=item[8],
                version=int(item[9]),
                status=JobStatus.RUNNING,
                worker_id=worker_id,
            )
            claimed_jobs.append(job)

        return claimed_jobs

    async def ack(
        self,
        job_id: str,
        queue: str,
        worker_id: str,
        lease_token: str,
        result: Any = None,
        terminal_ttl: int = 86400,
    ) -> tuple[bool, str]:
        """Atomically acknowledges a finished job with lease token fencing."""
        keys = [
            processing_key(queue),
            job_key(job_id),
            events_stream_key(),
        ]
        result_json = json.dumps(result) if result is not None else "{}"
        args = [job_id, worker_id, lease_token, result_json, terminal_ttl]
        res = await self._execute_script("ack", keys, args)
        success = bool(res and res[0] == 1)
        msg = res[1] if res else "UNKNOWN"
        return success, msg

    async def nack(
        self,
        job_id: str,
        queue: str,
        worker_id: str,
        lease_token: str,
        error: str,
        traceback: str = "",
        backoff_ms: int = 0,
        non_retryable: bool = False,
        terminal_ttl: int = 86400,
    ) -> tuple[bool, str]:
        """Atomically negative-acknowledges a failed job (retry or DLQ)."""
        keys = [
            processing_key(queue),
            delayed_key(queue),
            ready_key(queue),
            dlq_key(queue),
            job_key(job_id),
            events_stream_key(),
        ]
        args = [
            job_id,
            worker_id,
            lease_token,
            error,
            traceback,
            backoff_ms,
            1 if non_retryable else 0,
            terminal_ttl,
        ]
        res = await self._execute_script("nack", keys, args)
        success = bool(res and res[0] == 1)
        outcome = res[1] if res else "UNKNOWN"
        return success, outcome

    async def extend_lease(
        self,
        queue: str,
        worker_id: str,
        leases: list[tuple[str, str]],
        lease_duration_ms: int = 10000,
    ) -> list[str]:
        """Batch-extends leases for active in-flight jobs."""
        if not leases:
            return []

        keys = [processing_key(queue)]
        args: list[Any] = [worker_id, lease_duration_ms]
        for job_id, token in leases:
            args.extend([job_id, token])

        res = await self._execute_script("extend_lease", keys, args)
        return list(res) if res else []

    async def release(
        self,
        job_id: str,
        queue: str,
        worker_id: str,
        lease_token: str,
    ) -> tuple[bool, str]:
        """Releases an in-flight job back to ready without burning an attempt."""
        keys = [
            processing_key(queue),
            ready_key(queue),
            job_key(job_id),
            events_stream_key(),
        ]
        args = [job_id, worker_id, lease_token]
        res = await self._execute_script("release", keys, args)
        success = bool(res and res[0] == 1)
        msg = res[1] if res else "UNKNOWN"
        return success, msg

    async def promote_due(self, queue: str, limit: int = 200) -> int:
        """Promotes due delayed/retry jobs into ready queue."""
        keys = [
            delayed_key(queue),
            ready_key(queue),
            events_stream_key(),
        ]
        args = [limit]
        res = await self._execute_script("promote_due", keys, args)
        return int(res) if res else 0

    async def reap_expired(self, queue: str, limit: int = 100, grace_ms: int = 0) -> int:
        """Reaps expired processing leases, redelivering or routing to DLQ."""
        keys = [
            processing_key(queue),
            ready_key(queue),
            dlq_key(queue),
            events_stream_key(),
        ]
        args = [limit, grace_ms, 86400]
        res = await self._execute_script("reap_expired", keys, args)
        return int(res) if res else 0

    async def cancel(self, job_id: str, queue: str) -> tuple[bool, str]:
        """Cancels a job in ready/delayed or signals cooperative cancellation for running job."""
        keys = [
            ready_key(queue),
            delayed_key(queue),
            processing_key(queue),
            job_key(job_id),
            events_stream_key(),
        ]
        args = [job_id, 86400]
        res = await self._execute_script("cancel", keys, args)
        success = bool(res and res[0] == 1)
        status = res[1] if res else "UNKNOWN"
        return success, status

    async def requeue_dlq(
        self, job_id: str, queue: str, reset_attempts: bool = True
    ) -> tuple[bool, str]:
        """Requeues a dead-lettered job back to the ready queue."""
        keys = [
            dlq_key(queue),
            ready_key(queue),
            job_key(job_id),
            events_stream_key(),
        ]
        args = [job_id, 1 if reset_attempts else 0]
        res = await self._execute_script("requeue_dlq", keys, args)
        success = bool(res and res[0] == 1)
        msg = res[1] if res else "UNKNOWN"
        return success, msg

    async def get_job(self, job_id: str) -> dict[str, Any] | None:
        """Retrieves raw job hash from Redis."""
        raw = await self.client.hgetall(job_key(job_id))
        return raw if raw else None

    async def get_queue_lengths(self, queue: str) -> dict[str, int]:
        """Returns the count of jobs across all stages for a queue."""
        pipe = self.client.pipeline()
        pipe.zcard(ready_key(queue))
        pipe.zcard(delayed_key(queue))
        pipe.zcard(processing_key(queue))
        pipe.zcard(dlq_key(queue))
        r, d, p, dlq = await pipe.execute()
        return {"ready": r, "delayed": d, "processing": p, "dlq": dlq}

    async def list_queues(self) -> list[str]:
        """Returns list of all active queue names."""
        queues = await self.client.smembers(queues_set_key())
        return sorted(list(queues)) if queues else ["default"]

    async def register_worker(self, worker_id: str, info: dict[str, Any], ttl: int = 5) -> None:
        """Heartbeats worker liveness and registers into active workers set."""
        wkey = worker_key(worker_id)
        pipe = self.client.pipeline()
        pipe.hset(wkey, mapping={k: str(v) for k, v in info.items()})
        pipe.expire(wkey, ttl)
        pipe.sadd(workers_set_key(), worker_id)
        await pipe.execute()

    async def list_workers(self) -> list[dict[str, Any]]:
        """Returns list of active workers and cleans up expired ones."""
        worker_ids = await self.client.smembers(workers_set_key())
        if not worker_ids:
            return []

        pipe = self.client.pipeline()
        for wid in worker_ids:
            pipe.hgetall(worker_key(wid))
        results = await pipe.execute()

        active_workers: list[dict[str, Any]] = []
        dead_workers: list[str] = []

        for wid, data in zip(worker_ids, results, strict=False):
            if data:
                active_workers.append(data)
            else:
                dead_workers.append(wid)

        if dead_workers:
            await self.client.srem(workers_set_key(), *dead_workers)

        return active_workers

    async def close(self) -> None:
        """Closes the Redis connection pool."""
        aclose_fn = getattr(self.client, "aclose", None) or self.client.close
        await aclose_fn()
