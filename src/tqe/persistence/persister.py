"""Persister service that consumes the Redis events stream and persists job state to Postgres."""

import asyncio
import json
import logging
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from tqe.broker.keys import events_stream_key
from tqe.broker.redis_broker import RedisBroker
from tqe.config import settings
from tqe.persistence.db import get_async_session
from tqe.persistence.tables import JobEventRecord, JobRecord

logger = logging.getLogger(__name__)


class PersisterProcess:
    """Worker-independent event stream consumer that synchronizes job history to PostgreSQL."""

    def __init__(
        self,
        redis_url: str | None = None,
        batch_size: int | None = None,
        poll_interval: float | None = None,
        consumer_name: str = "persister-1",
        group_name: str = "persister_group",
    ) -> None:
        self.redis_url = redis_url or settings.redis_url
        self.batch_size = batch_size or settings.persister_batch_size
        self.poll_interval = poll_interval or settings.persister_poll_interval
        self.consumer_name = consumer_name
        self.group_name = group_name

        self.broker = RedisBroker(self.redis_url)
        self._running = False
        self._last_autoclaim = 0.0

    async def _setup_stream_group(self) -> None:
        """Ensures the consumer group exists on the events stream."""
        stream = events_stream_key()
        try:
            await self.broker.client.xgroup_create(stream, self.group_name, id="0", mkstream=True)
            logger.info("Created consumer group '%s' on stream '%s'", self.group_name, stream)
        except Exception as e:
            if "BUSYGROUP" in str(e):
                pass
            else:
                logger.warning("Consumer group init: %s", e)

    async def process_batch(self) -> int:
        """Consumes a batch of events, applies versioned updates, and XACKs upon DB commit."""
        stream = events_stream_key()

        # 1. Periodically reclaim stale pending entries (every 30s)
        loop_time = asyncio.get_running_loop().time()
        if loop_time - self._last_autoclaim > 30.0:
            try:
                autoclaimed = await self.broker.client.xautoclaim(
                    stream, self.group_name, self.consumer_name, min_idle_time=30000, count=50
                )
                if autoclaimed and autoclaimed[1]:
                    logger.info("XAUTOCLAIM recovered %d stale pending events", len(autoclaimed[1]))
            except Exception as e:
                logger.debug("XAUTOCLAIM pass: %s", e)
            self._last_autoclaim = loop_time

        # 2. Read new events from consumer group
        try:
            res = await self.broker.client.xreadgroup(
                self.group_name,
                self.consumer_name,
                {stream: ">"},
                count=self.batch_size,
                block=int(self.poll_interval * 1000),
            )
        except Exception as e:
            logger.error("Error reading events from Redis: %s", e)
            return 0

        if not res or not res[0][1]:
            return 0

        entries = res[0][1]
        entry_ids: list[str] = []

        async with get_async_session() as session:
            for entry_id, fields in entries:
                entry_ids.append(entry_id)
                event_id = fields.get("event_id") or entry_id
                job_id = fields.get("job_id")
                event_type = fields.get("event_type", "unknown")
                version = int(fields.get("version", 1))
                ts_ms = int(fields.get("timestamp", 0))
                ts = (
                    datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
                    if ts_ms > 0
                    else datetime.now(UTC)
                )

                if not job_id:
                    continue

                # Deduplication check
                stmt = select(JobEventRecord).where(JobEventRecord.event_id == event_id)
                existing_ev = (await session.execute(stmt)).scalar_one_or_none()
                if existing_ev:
                    continue

                # Query existing job record in Postgres
                stmt_j = select(JobRecord).where(JobRecord.id == job_id)
                job_rec = (await session.execute(stmt_j)).scalar_one_or_none()

                if job_rec and version >= job_rec.version:
                    job_rec.version = version

                    if event_type == "claimed":
                        job_rec.status = "running"
                        job_rec.worker_id = fields.get("worker_id")
                        job_rec.started_at = ts
                        if "attempts" in fields:
                            job_rec.attempts = int(fields["attempts"])
                    elif event_type == "completed":
                        job_rec.status = "completed"
                        job_rec.completed_at = ts
                        res_str = fields.get("result")
                        if res_str:
                            try:
                                job_rec.result = json.loads(res_str)
                            except Exception:
                                job_rec.result = res_str
                    elif event_type == "retry":
                        job_rec.status = "queued"
                        job_rec.worker_id = None
                        job_rec.last_error = fields.get("error")
                        if "attempts" in fields:
                            job_rec.attempts = int(fields["attempts"])
                    elif event_type == "dead_lettered":
                        job_rec.status = "dead_letter"
                        job_rec.failed_at = ts
                        job_rec.last_error = fields.get("error")
                        job_rec.traceback = fields.get("traceback")
                        if "attempts" in fields:
                            job_rec.attempts = int(fields["attempts"])
                    elif event_type == "cancelled":
                        job_rec.status = "cancelled"
                        job_rec.completed_at = ts
                    elif event_type in ("requeued", "reaped"):
                        job_rec.status = "queued"
                        job_rec.worker_id = None
                        if "attempts" in fields:
                            job_rec.attempts = int(fields["attempts"])

                # Insert audit event history
                res_val: Any = None
                if "result" in fields:
                    try:
                        res_val = json.loads(fields["result"])
                    except Exception:
                        res_val = fields["result"]

                ev_record = JobEventRecord(
                    event_id=event_id,
                    job_id=job_id,
                    event_type=event_type,
                    version=version,
                    timestamp=ts,
                    worker_id=fields.get("worker_id"),
                    error=fields.get("error"),
                    traceback=fields.get("traceback"),
                    result=res_val,
                    details={
                        k: v for k, v in fields.items() if k not in ("error", "traceback", "result")
                    },
                )
                session.add(ev_record)

            try:
                await session.commit()
            except IntegrityError:
                await session.rollback()

        # Acknowledge stream entries in Redis only after Postgres commit succeeds
        if entry_ids:
            try:
                await self.broker.client.xack(stream, self.group_name, *entry_ids)
            except Exception as e:
                logger.error("Error acknowledging stream entries: %s", e)

        return len(entry_ids)

    async def run(self) -> None:
        """Main persister consumption loop."""
        logger.info("Persister process started: %s", self.consumer_name)
        await self._setup_stream_group()
        self._running = True

        while self._running:
            try:
                processed = await self.process_batch()
                if processed == 0:
                    await asyncio.sleep(self.poll_interval)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Persister loop exception: %s", e)
                await asyncio.sleep(1.0)

        await self.broker.close()
        logger.info("Persister process stopped")

    def stop(self) -> None:
        self._running = False
