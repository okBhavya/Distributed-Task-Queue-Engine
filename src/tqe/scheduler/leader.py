"""Leader election for distributed scheduler using Redis distributed lock."""

import asyncio
import logging
from typing import Any
from uuid import uuid4

from tqe.broker.keys import scheduler_lock_key
from tqe.broker.redis_broker import RedisBroker
from tqe.config import settings
from tqe.scheduler.promoter import Promoter
from tqe.scheduler.reaper import Reaper
from tqe.scheduler.reconciler import Reconciler
from tqe.scheduler.retention import RetentionCleaner

logger = logging.getLogger(__name__)

# Lua script for safe lock release (only if value matches instance_id)
RELEASE_LOCK_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
else
    return 0
end
"""


class SchedulerProcess:
    """High-availability scheduler process with Redis leader election."""

    def __init__(
        self,
        redis_url: str | None = None,
        lock_ttl: float | None = None,
        poll_interval: float | None = None,
        instance_id: str | None = None,
    ) -> None:
        self.redis_url = redis_url or settings.redis_url
        self.lock_ttl = lock_ttl or settings.scheduler_lock_ttl
        self.poll_interval = poll_interval or settings.scheduler_poll_interval
        self.instance_id = instance_id or f"sched-{uuid4().hex[:8]}"

        self.broker = RedisBroker(self.redis_url)
        self.promoter = Promoter(self.broker, poll_interval=self.poll_interval)
        self.reaper = Reaper(self.broker, poll_interval=1.0)
        self.retention = RetentionCleaner(self.broker, interval=settings.scheduler_prune_interval)
        self.reconciler = Reconciler(self.broker, interval=settings.scheduler_reconcile_interval)

        self.is_leader = False
        self._stopping = False
        self._leader_tasks: list[asyncio.Task[Any]] = []

    async def _try_acquire_leader(self) -> bool:
        """Attempts to acquire or extend the leader election lock."""
        lock_key = scheduler_lock_key()
        ttl_seconds = int(self.lock_ttl)

        if not self.is_leader:
            # Try to acquire
            acquired = await self.broker.client.set(
                lock_key, self.instance_id, nx=True, ex=ttl_seconds
            )
            return bool(acquired)
        else:
            # Renew existing lock
            current_holder = await self.broker.client.get(lock_key)
            if current_holder == self.instance_id:
                await self.broker.client.expire(lock_key, ttl_seconds)
                return True
            return False

    async def _start_leadership(self) -> None:
        """Starts scheduler leader duties: promoter, reaper, retention, and reconciler."""
        logger.info(
            "Scheduler instance %s elected as leader. Starting tasks.",
            self.instance_id,
        )
        self._leader_tasks = [
            asyncio.create_task(self.promoter.run()),
            asyncio.create_task(self.reaper.run()),
            asyncio.create_task(self.retention.run()),
            asyncio.create_task(self.reconciler.run()),
        ]

    async def _stop_leadership(self) -> None:
        """Stops active scheduler tasks when leadership is lost or surrendered."""
        logger.info("Scheduler instance %s stepping down as leader.", self.instance_id)
        self.promoter.stop()
        self.reaper.stop()
        self.retention.stop()
        self.reconciler.stop()

        for t in self._leader_tasks:
            if not t.done():
                t.cancel()

        if self._leader_tasks:
            await asyncio.gather(*self._leader_tasks, return_exceptions=True)
            self._leader_tasks.clear()

    async def release_lock(self) -> None:
        """Voluntarily releases leader lock upon shutdown."""
        try:
            await self.broker.client.eval(
                RELEASE_LOCK_LUA, 1, scheduler_lock_key(), self.instance_id
            )
        except Exception as e:
            logger.error("Error releasing leader lock: %s", e)

    async def run(self) -> None:
        """Main HA leader election loop."""
        logger.info("Scheduler process starting: instance_id=%s", self.instance_id)
        self._stopping = False

        try:
            while not self._stopping:
                became_or_remained_leader = await self._try_acquire_leader()

                if became_or_remained_leader and not self.is_leader:
                    self.is_leader = True
                    await self._start_leadership()
                elif not became_or_remained_leader and self.is_leader:
                    self.is_leader = False
                    await self._stop_leadership()

                # Sleep before next leader check
                sleep_time = min(self.poll_interval, self.lock_ttl / 3.0)
                await asyncio.sleep(sleep_time)

        finally:
            if self.is_leader:
                await self._stop_leadership()
                await self.release_lock()
            await self.broker.close()
            logger.info("Scheduler process stopped: %s", self.instance_id)

    def stop(self) -> None:
        self._stopping = True
