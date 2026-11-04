"""Scheduler reaper for reclaiming expired leases from dead or slow workers."""

import asyncio
import logging

from tqe.broker.redis_broker import RedisBroker

logger = logging.getLogger(__name__)


class Reaper:
    """Detects expired worker leases in processing ZSETs and redelivers or DLQs them."""

    def __init__(self, broker: RedisBroker, poll_interval: float = 1.0) -> None:
        self.broker = broker
        self.poll_interval = poll_interval
        self._running = False

    async def run_once(self) -> int:
        """Runs a single reaping pass across all active queues."""
        queues = await self.broker.list_queues()
        total_reaped = 0
        for q in queues:
            reaped = await self.broker.reap_expired(queue=q, limit=100, grace_ms=0)
            if reaped > 0:
                logger.info("Reaped %d expired job leases in queue %s", reaped, q)
                total_reaped += reaped
        return total_reaped

    async def run(self) -> None:
        """Continuous reaper loop."""
        self._running = True
        while self._running:
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("Reaper error: %s", e)
            await asyncio.sleep(self.poll_interval)

    def stop(self) -> None:
        self._running = False
