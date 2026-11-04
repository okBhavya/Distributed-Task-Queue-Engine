"""Scheduler promoter for moving due delayed and retry jobs to ready queue."""

import asyncio
import logging

from tqe.broker.redis_broker import RedisBroker

logger = logging.getLogger(__name__)


class Promoter:
    """Promotes scheduled and backoff-retry jobs whose ready-at timestamp has arrived."""

    def __init__(self, broker: RedisBroker, poll_interval: float = 0.5) -> None:
        self.broker = broker
        self.poll_interval = poll_interval
        self._running = False

    async def run_once(self) -> int:
        """Runs a single promotion cycle across all active queues."""
        queues = await self.broker.list_queues()
        total_promoted = 0
        for q in queues:
            promoted = await self.broker.promote_due(queue=q, limit=200)
            if promoted > 0:
                logger.debug("Promoted %d due jobs in queue %s", promoted, q)
                total_promoted += promoted
        return total_promoted

    async def run(self) -> None:
        """Continuous promotion loop."""
        self._running = True
        while self._running:
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("Promoter error: %s", e)
            await asyncio.sleep(self.poll_interval)

    def stop(self) -> None:
        self._running = False
