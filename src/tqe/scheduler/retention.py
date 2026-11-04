"""Retention and cleanup tasks for pruning old metric buckets and dead worker records."""

import asyncio
import logging
import time

from tqe.broker.keys import metrics_key
from tqe.broker.redis_broker import RedisBroker

logger = logging.getLogger(__name__)


class RetentionCleaner:
    """Periodically prunes stale data from Redis."""

    def __init__(self, broker: RedisBroker, interval: float = 60.0) -> None:
        self.broker = broker
        self.interval = interval
        self._running = False

    async def run_once(self) -> None:
        """Cleans dead workers and prunes expired metric keys."""
        # 1. Clean dead workers
        await self.broker.list_workers()

        # 2. Prune old metrics older than 2 hours
        now_sec = int(time.time())
        oldest_keep = now_sec - 7200
        # Scan and clean up any metrics older than oldest_keep
        pipe = self.broker.client.pipeline()
        for s in range(oldest_keep - 120, oldest_keep):
            pipe.delete(metrics_key(s))
        await pipe.execute()

    async def run(self) -> None:
        self._running = True
        while self._running:
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("Retention cleaner error: %s", e)
            await asyncio.sleep(self.interval)

    def stop(self) -> None:
        self._running = False
