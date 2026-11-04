"""Worker heartbeat and periodic batch lease extension."""

import asyncio
import contextlib
import logging
import os
import socket
import time
from typing import Any

from tqe.broker.redis_broker import RedisBroker
from tqe.models import Job

logger = logging.getLogger(__name__)


class HeartbeatManager:
    """Maintains worker liveness and extends in-flight leases in batches."""

    def __init__(
        self,
        broker: RedisBroker,
        worker_id: str,
        queues: list[str],
        concurrency: int,
        interval: float = 2.0,
        lease_duration: float = 10.0,
    ) -> None:
        self.broker = broker
        self.worker_id = worker_id
        self.queues = queues
        self.concurrency = concurrency
        self.interval = interval
        self.lease_duration = lease_duration
        self.started_at = int(time.time() * 1000)
        self.processed_count = 0
        self.failed_count = 0
        self._running = False
        self._task: asyncio.Task[None] | None = None

    def start(self, in_flight: dict[str, tuple[Job, asyncio.Task[Any]]]) -> None:
        self._running = True
        self._task = asyncio.create_task(self._run_loop(in_flight))

    async def stop(self) -> None:
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task

    async def _run_loop(
        self,
        in_flight: dict[str, tuple[Job, asyncio.Task[Any]]],
    ) -> None:
        hostname = socket.gethostname()
        pid = os.getpid()

        while self._running:
            try:
                # 1. Update worker liveness heartbeat
                info = {
                    "worker_id": self.worker_id,
                    "host": hostname,
                    "pid": pid,
                    "concurrency": self.concurrency,
                    "queues": ",".join(self.queues),
                    "in_flight_count": len(in_flight),
                    "processed_count": self.processed_count,
                    "failed_count": self.failed_count,
                    "started_at": self.started_at,
                    "last_heartbeat": int(time.time() * 1000),
                }
                ttl = int(self.interval * 3)
                await self.broker.register_worker(self.worker_id, info, ttl=max(ttl, 6))

                # 2. Batch-extend leases for all in-flight jobs
                by_queue: dict[str, list[tuple[str, str, asyncio.Task[Any]]]] = {}
                for job_id, (job, task_obj) in list(in_flight.items()):
                    if job.lease_token:
                        by_queue.setdefault(job.queue, []).append(
                            (job_id, job.lease_token, task_obj)
                        )

                lease_duration_ms = int(self.lease_duration * 1000)
                for q, items in by_queue.items():
                    leases = [(item[0], item[1]) for item in items]
                    results = await self.broker.extend_lease(
                        q, self.worker_id, leases, lease_duration_ms=lease_duration_ms
                    )

                    for (job_id, _token, task_obj), res in zip(items, results, strict=False):
                        if res == "LOST_LEASE":
                            logger.warning(
                                "Lost lease for in-flight job, cancelling handler",
                                extra={"job_id": job_id, "worker_id": self.worker_id},
                            )
                            if not task_obj.done():
                                task_obj.cancel()
                        elif res == "CANCEL_REQUESTED":
                            logger.info(
                                "Cancellation requested for in-flight job, cancelling handler",
                                extra={"job_id": job_id, "worker_id": self.worker_id},
                            )
                            if not task_obj.done():
                                task_obj.cancel()

            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("Heartbeat error: %s", e)

            await asyncio.sleep(self.interval)
