"""Worker runner process managing concurrency, task execution, and graceful shutdown."""

import asyncio
import contextlib
import logging
import os
import random
import signal
import traceback
from concurrent.futures import ProcessPoolExecutor
from typing import Any
from uuid import uuid4

# Ensure sample tasks are registered
import tqe.tasks.samples  # noqa: F401
from tqe.broker.redis_broker import RedisBroker
from tqe.config import settings
from tqe.logging import current_attempt, current_job_id, current_worker_id
from tqe.models import Job
from tqe.worker.heartbeat import HeartbeatManager
from tqe.worker.registry import TaskRegistry, default_registry
from tqe.worker.retry import NonRetryableError, calculate_backoff_ms

logger = logging.getLogger(__name__)


class WorkerRunner:
    """Asyncio worker process executing claimed tasks with strict concurrency control."""

    def __init__(
        self,
        queues: list[str] | None = None,
        concurrency: int | None = None,
        worker_id: str | None = None,
        redis_url: str | None = None,
        registry: TaskRegistry | None = None,
        grace_period: float = 5.0,
        lease_duration: float = 10.0,
    ) -> None:
        self.queues = queues or settings.worker_queues
        resolved_concurrency = settings.worker_concurrency if concurrency is None else concurrency
        if resolved_concurrency <= 0:
            raise ValueError(f"Worker concurrency must be positive, got {resolved_concurrency}")
        self.concurrency = resolved_concurrency
        self.worker_id = worker_id or f"worker-{uuid4().hex[:8]}"
        self.redis_url = redis_url or settings.redis_url
        self.registry = registry or default_registry
        self.grace_period = grace_period
        self.lease_duration = lease_duration

        self.broker = RedisBroker(self.redis_url)
        self.heartbeat = HeartbeatManager(
            broker=self.broker,
            worker_id=self.worker_id,
            queues=self.queues,
            concurrency=self.concurrency,
            interval=settings.worker_heartbeat_interval,
            lease_duration=self.lease_duration,
        )

        self.in_flight: dict[str, tuple[Job, asyncio.Task[Any]]] = {}
        self._stopping = False
        self._stop_event = asyncio.Event()
        self._executor: ProcessPoolExecutor | None = None
        self._lag_task: asyncio.Task[None] | None = None

    async def _monitor_loop_lag(self) -> None:
        """Detects and logs when event loop latency exceeds threshold."""
        interval = 1.0
        while not self._stopping:
            t0 = asyncio.get_running_loop().time()
            await asyncio.sleep(interval)
            t1 = asyncio.get_running_loop().time()
            lag = (t1 - t0) - interval
            if lag > 0.1:
                logger.warning(
                    "Event loop lag detected: %.3fs (threshold 0.100s)",
                    lag,
                    extra={"worker_id": self.worker_id},
                )

    def _setup_signal_handlers(self) -> None:
        """Hooks SIGINT and SIGTERM for graceful shutdown."""
        loop = asyncio.get_running_loop()

        def _handler() -> None:
            if not self._stopping:
                logger.info("Shutdown signal received, initiating graceful shutdown")
                self._stopping = True
                self._stop_event.set()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _handler)
            except NotImplementedError:
                # Windows event loop doesn't support add_signal_handler for all signals
                signal.signal(sig, lambda *_: _handler())

    async def run(self) -> None:
        """Main lifecycle loop of the worker process."""
        logger.info(
            "Worker starting: concurrency=%d, queues=%s",
            self.concurrency,
            self.queues,
            extra={"worker_id": self.worker_id},
        )
        self._setup_signal_handlers()
        self._executor = ProcessPoolExecutor(max_workers=max(1, (os.cpu_count() or 2) // 2))
        self.heartbeat.start(self.in_flight)
        self._lag_task = asyncio.create_task(self._monitor_loop_lag())

        backoff = 0.02
        try:
            while not self._stopping:
                free_slots = self.concurrency - len(self.in_flight)
                if free_slots <= 0:
                    # Wait for at least one in-flight task to finish
                    tasks = [t for _, t in self.in_flight.values() if not t.done()]
                    if tasks:
                        done, _ = await asyncio.wait(
                            tasks, return_when=asyncio.FIRST_COMPLETED, timeout=0.1
                        )
                    else:
                        await asyncio.sleep(0.01)
                    continue

                jobs_claimed = 0
                for q in self.queues:
                    if self._stopping:
                        break
                    slots_to_claim = min(free_slots, 50)
                    if slots_to_claim <= 0:
                        break

                    lease_ms = int(self.lease_duration * 1000)
                    claimed = await self.broker.claim(
                        queue=q,
                        worker_id=self.worker_id,
                        count=slots_to_claim,
                        lease_duration_ms=lease_ms,
                    )
                    for job in claimed:
                        task_obj = asyncio.create_task(self._execute_job(job))
                        self.in_flight[job.id] = (job, task_obj)
                        jobs_claimed += 1
                        free_slots -= 1

                if jobs_claimed == 0:
                    # Adaptive idle backoff with full jitter to avoid busy spins
                    jitter = random.uniform(0.5, 1.5)
                    await asyncio.sleep(backoff * jitter)
                    backoff = min(0.25, backoff * 1.5)
                else:
                    backoff = 0.02

        finally:
            await self._graceful_shutdown()

    async def _safe_nack(
        self,
        job: Job,
        error: str,
        traceback_text: str = "",
        backoff_ms: int = 0,
        non_retryable: bool = False,
    ) -> None:
        """Negative-acknowledges a job and logs broker failures without masking task cleanup."""
        try:
            await self.broker.nack(
                job_id=job.id,
                queue=job.queue,
                worker_id=self.worker_id,
                lease_token=job.lease_token or "",
                error=error,
                traceback=traceback_text,
                backoff_ms=backoff_ms,
                non_retryable=non_retryable,
            )
        except Exception as nack_err:
            logger.error(
                "Failed to nack job %s: %s",
                job.id,
                nack_err,
                extra={"job_id": job.id, "worker_id": self.worker_id, "attempt": job.attempts},
            )

    async def _execute_job(self, job: Job) -> None:
        """Executes a single claimed job with timeout, retry, and DLQ handling."""
        current_job_id.set(job.id)
        current_worker_id.set(self.worker_id)
        current_attempt.set(job.attempts)

        logger.debug(
            "Starting job: task=%s, attempt=%d",
            job.task,
            job.attempts,
            extra={"job_id": job.id, "worker_id": self.worker_id, "attempt": job.attempts},
        )

        task_def = self.registry.get(job.task)
        if not task_def:
            error_msg = f"Task '{job.task}' is not registered"
            logger.error(
                error_msg,
                extra={"job_id": job.id, "worker_id": self.worker_id, "attempt": job.attempts},
            )
            await self.broker.nack(
                job_id=job.id,
                queue=job.queue,
                worker_id=self.worker_id,
                lease_token=job.lease_token or "",
                error=error_msg,
                non_retryable=True,
            )
            self.heartbeat.failed_count += 1
            self.in_flight.pop(job.id, None)
            return

        timeout = job.timeout_seconds or task_def.timeout_seconds

        try:
            if task_def.cpu_bound:
                loop = asyncio.get_running_loop()
                result = await asyncio.wait_for(
                    loop.run_in_executor(self._executor, task_def.func, job.payload),
                    timeout=timeout,
                )
            else:
                call_res = task_def.func(job.payload)
                if asyncio.iscoroutine(call_res):
                    result = await asyncio.wait_for(call_res, timeout=timeout)
                else:
                    result = call_res

            # Success: acknowledge
            await self.broker.ack(
                job_id=job.id,
                queue=job.queue,
                worker_id=self.worker_id,
                lease_token=job.lease_token or "",
                result=result,
            )
            self.heartbeat.processed_count += 1
            logger.debug(
                "Completed job: task=%s",
                job.task,
                extra={"job_id": job.id, "worker_id": self.worker_id, "attempt": job.attempts},
            )

        except TimeoutError:
            err_msg = f"Job timed out after {timeout} seconds"
            tb = "TimeoutError"
            backoff_ms = calculate_backoff_ms(
                job.attempts, task_def.base_backoff_ms, task_def.max_backoff_ms
            )
            logger.warning(
                err_msg,
                extra={"job_id": job.id, "worker_id": self.worker_id, "attempt": job.attempts},
            )
            await self._safe_nack(
                job,
                error=err_msg,
                traceback_text=tb,
                backoff_ms=backoff_ms,
                non_retryable=False,
            )
            self.heartbeat.failed_count += 1

        except NonRetryableError as e:
            err_msg = str(e)
            tb = traceback.format_exc(limit=10)
            logger.warning(
                "Non-retryable error in job: %s",
                err_msg,
                extra={"job_id": job.id, "worker_id": self.worker_id, "attempt": job.attempts},
            )
            await self.broker.nack(
                job_id=job.id,
                queue=job.queue,
                worker_id=self.worker_id,
                lease_token=job.lease_token or "",
                error=err_msg,
                traceback=tb,
                non_retryable=True,
            )
            self.heartbeat.failed_count += 1

        except asyncio.CancelledError:
            # If stopping, let graceful shutdown handle releasing
            if self._stopping:
                raise
            logger.info(
                "Job cancelled via lost lease or cancellation signal",
                extra={"job_id": job.id, "worker_id": self.worker_id},
            )
            raise

        except Exception as e:
            err_msg = str(e)
            tb = traceback.format_exc(limit=10)
            backoff_ms = calculate_backoff_ms(
                job.attempts, task_def.base_backoff_ms, task_def.max_backoff_ms
            )
            logger.warning(
                "Job attempt %d failed: %s (backoff %dms)",
                job.attempts,
                err_msg,
                backoff_ms,
                extra={"job_id": job.id, "worker_id": self.worker_id, "attempt": job.attempts},
            )
            await self._safe_nack(
                job,
                error=err_msg,
                traceback_text=tb,
                backoff_ms=backoff_ms,
                non_retryable=False,
            )
            self.heartbeat.failed_count += 1

        finally:
            self.in_flight.pop(job.id, None)

    async def _graceful_shutdown(self) -> None:
        """Waits for active jobs within grace period, releasing remaining unfinished ones."""
        logger.info(
            "Graceful shutdown: %d jobs in flight, waiting up to %.1fs",
            len(self.in_flight),
            self.grace_period,
            extra={"worker_id": self.worker_id},
        )
        if self._lag_task:
            self._lag_task.cancel()

        # Capture snapshot of in-flight jobs before grace period
        snapshot = list(self.in_flight.values())

        if snapshot:
            tasks = [t for _, t in snapshot if not t.done()]
            if tasks:
                try:
                    await asyncio.wait_for(
                        asyncio.shield(asyncio.gather(*tasks, return_exceptions=True)),
                        timeout=self.grace_period,
                    )
                except TimeoutError:
                    logger.warning("Grace period expired, releasing remaining jobs")

        # For any job that did not finish within grace period, cancel and release in Redis
        for job, task_obj in snapshot:
            if not task_obj.done():
                task_obj.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task_obj
                if job.lease_token:
                    try:
                        ok, msg = await self.broker.release(
                            job.id, job.queue, self.worker_id, job.lease_token
                        )
                        logger.info(
                            "Released job %s back to ready queue (result=%s, msg=%s)",
                            job.id,
                            ok,
                            msg,
                        )
                    except Exception as e:
                        logger.error("Error releasing job %s: %s", job.id, e)

        self.in_flight.clear()
        await self.heartbeat.stop()

        if self._executor:
            self._executor.shutdown(wait=False, cancel_futures=True)

        await self.broker.close()
        logger.info("Worker shutdown complete", extra={"worker_id": self.worker_id})
