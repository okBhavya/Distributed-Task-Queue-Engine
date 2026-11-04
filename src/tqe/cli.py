"""TQE Command-Line Interface (CLI).

All heavy dependencies (FastAPI, SQLAlchemy, Streamlit) are imported lazily
so lightweight worker processes remain under memory targets.
"""

import asyncio
import json
import logging
import sys
from typing import Any

import click

from tqe.config import settings
from tqe.logging import configure_logging

logger = logging.getLogger("tqe.cli")


@click.group()
def main() -> None:
    """TQE - Distributed Task Queue Engine CLI."""


@main.command()
@click.option("--queues", "-q", default=None, help="Comma-separated queue names to process")
@click.option("--concurrency", "-c", default=None, type=int, help="Number of concurrent task slots")
def worker(queues: str | None, concurrency: int | None) -> None:
    """Run the worker process."""
    configure_logging(level=settings.log_level, log_format=settings.log_format)
    from tqe.worker.runner import WorkerRunner

    q_list = (
        [q.strip() for q in queues.split(",") if q.strip()] if queues else settings.worker_queues
    )
    c = concurrency or settings.worker_concurrency

    runner = WorkerRunner(queues=q_list, concurrency=c)
    asyncio.run(runner.run())


@main.command()
def scheduler() -> None:
    """Run the scheduler process with leader election."""
    configure_logging(level=settings.log_level, log_format=settings.log_format)
    from tqe.scheduler.leader import SchedulerProcess

    proc = SchedulerProcess()
    asyncio.run(proc.run())


@main.command()
def persister() -> None:
    """Run the event stream persister process."""
    configure_logging(level=settings.log_level, log_format=settings.log_format)
    from tqe.persistence.persister import PersisterProcess

    proc = PersisterProcess()
    asyncio.run(proc.run())


@main.command()
@click.option("--host", default=None, help="Bind host")
@click.option("--port", default=None, type=int, help="Bind port")
def api(host: str | None, port: int | None) -> None:
    """Run the FastAPI web API server."""
    import uvicorn

    h = host or settings.api_host
    p = port or settings.api_port
    uvicorn.run("tqe.api.app:app", host=h, port=p, reload=False, log_config=None)


@main.command()
@click.option("--port", default=8501, type=int, help="Port to bind dashboard")
def dashboard(port: int) -> None:
    """Run the Streamlit live monitoring dashboard."""
    import subprocess

    cmd = [
        sys.executable,
        "-m",
        "streamlit",
        "run",
        "dashboard/app.py",
        "--server.port",
        str(port),
        "--server.headless",
        "true",
    ]
    subprocess.check_call(cmd)


@main.command()
def migrate() -> None:
    """Run database migrations."""
    import subprocess

    cmd = [sys.executable, "-m", "alembic", "upgrade", "head"]
    subprocess.check_call(cmd)


@main.command()
@click.argument("task")
@click.option("--payload", "-p", default="{}", help="JSON payload")
@click.option("--queue", "-q", default="default", help="Queue name")
@click.option("--priority", default=5, type=int, help="Priority (0 highest to 9 lowest)")
@click.option("--delay", default=0.0, type=float, help="Delay in seconds")
@click.option("--max-attempts", default=3, type=int, help="Max execution attempts")
@click.option("--timeout", default=60.0, type=float, help="Timeout in seconds")
@click.option("--idempotency-key", default=None, help="Optional idempotency deduplication key")
@click.option("--api-url", default="http://localhost:8000", help="TQE API URL")
def submit(
    task: str,
    payload: str,
    queue: str,
    priority: int,
    delay: float,
    max_attempts: int,
    timeout: float,
    idempotency_key: str | None,
    api_url: str,
) -> None:
    """Submit a task to the queue."""
    from tqe.client import TQEClient

    try:
        parsed_payload = json.loads(payload)
    except Exception as exc:
        click.echo(f"Error parsing payload JSON: {exc}", err=True)
        sys.exit(1)

    async def _run() -> None:
        async with TQEClient(base_url=api_url) as client:
            job = await client.submit_job(
                task=task,
                payload=parsed_payload,
                queue=queue,
                priority=priority,
                delay_seconds=delay,
                max_attempts=max_attempts,
                timeout_seconds=timeout,
                idempotency_key=idempotency_key,
            )
            click.echo(f"Submitted job: {job.id} (queue: {job.queue}, priority: {job.priority})")

    asyncio.run(_run())


@main.command()
@click.argument("file_path", type=click.Path(exists=True))
@click.option("--api-url", default="http://localhost:8000", help="TQE API URL")
def batch(file_path: str, api_url: str) -> None:
    """Submit a batch of jobs from a JSONL file."""
    from tqe.client import TQEClient

    jobs_data: list[dict[str, Any]] = []
    with open(file_path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                jobs_data.append(json.loads(line))

    click.echo(f"Loaded {len(jobs_data)} jobs from {file_path}")

    async def _run() -> None:
        async with TQEClient(base_url=api_url) as client:
            # Chunk in batches of 1000
            for i in range(0, len(jobs_data), 1000):
                chunk = jobs_data[i : i + 1000]
                submitted = await client.submit_batch(chunk)
                click.echo(f"Submitted chunk of {len(submitted)} jobs.")

    asyncio.run(_run())


@main.command()
@click.argument("job_id")
@click.option("--api-url", default="http://localhost:8000", help="TQE API URL")
def status(job_id: str, api_url: str) -> None:
    """Inspect job status and event history."""
    from tqe.client import TQEClient

    async def _run() -> None:
        async with TQEClient(base_url=api_url) as client:
            job = await client.get_job(job_id)
            click.echo(json.dumps(job, indent=2, default=str))

    asyncio.run(_run())


@main.command()
@click.option("--api-url", default="http://localhost:8000", help="TQE API URL")
def queues(api_url: str) -> None:
    """List all queues and state counts."""
    from tqe.client import TQEClient

    async def _run() -> None:
        async with TQEClient(base_url=api_url) as client:
            data = await client.list_queues()
            header = (
                f"{'Queue':<15} {'Ready':<10} {'Delayed':<10} "
                f"{'Processing':<12} {'DLQ':<10} {'Total':<10}"
            )
            click.echo(header)
            click.echo("-" * 70)
            for q in data:
                line = (
                    f"{q['name']:<15} {q['ready']:<10} {q['delayed']:<10} "
                    f"{q['processing']:<12} {q['dlq']:<10} {q['total']:<10}"
                )
                click.echo(line)

    asyncio.run(_run())


@main.command()
@click.option("--api-url", default="http://localhost:8000", help="TQE API URL")
def workers(api_url: str) -> None:
    """List active workers and health."""
    from tqe.client import TQEClient

    async def _run() -> None:
        async with TQEClient(base_url=api_url) as client:
            data = await client.list_workers()
            header = (
                f"{'Worker ID':<25} {'Status':<10} {'Concurrency':<12} "
                f"{'Active':<8} {'Processed':<10} {'Failed':<10}"
            )
            click.echo(header)
            click.echo("-" * 80)
            for w in data:
                line = (
                    f"{w['worker_id']:<25} {w['status']:<10} {w['concurrency']:<12} "
                    f"{w['active_jobs']:<8} {w['processed_count']:<10} {w['failed_count']:<10}"
                )
                click.echo(line)

    asyncio.run(_run())


@main.group()
def dlq() -> None:
    """Dead letter queue management."""


@dlq.command("list")
@click.option("--queue", "-q", default="default", help="Queue name")
@click.option("--limit", "-n", default=20, type=int, help="Limit items")
@click.option("--api-url", default="http://localhost:8000", help="TQE API URL")
def dlq_list(queue: str, limit: int, api_url: str) -> None:
    """List dead letter jobs."""
    from tqe.client import TQEClient

    async def _run() -> None:
        async with TQEClient(base_url=api_url) as client:
            items = await client.list_dlq(queue=queue, limit=limit)
            click.echo(f"Dead letters in '{queue}' ({len(items)} items):")
            for item in items:
                line = (
                    f"ID: {item['id']} | Task: {item['task']} | "
                    f"Attempts: {item['attempts']}/{item['max_attempts']} | "
                    f"Error: {item['last_error']}"
                )
                click.echo(line)

    asyncio.run(_run())


@dlq.command("requeue")
@click.option("--queue", "-q", default="default", help="Queue name")
@click.option("--job-id", default=None, help="Specific job ID to requeue")
@click.option("--limit", "-n", default=100, type=int, help="Batch limit to requeue")
@click.option("--api-url", default="http://localhost:8000", help="TQE API URL")
def dlq_requeue(queue: str, job_id: str | None, limit: int, api_url: str) -> None:
    """Requeue dead letters back to ready queue."""
    from tqe.client import TQEClient

    async def _run() -> None:
        async with TQEClient(base_url=api_url) as client:
            res = await client.requeue_dlq(queue=queue, job_id=job_id, limit=limit)
            click.echo(f"Requeued {res.get('requeued_count', 0)} jobs from DLQ.")

    asyncio.run(_run())


@dlq.command("purge")
@click.option("--queue", "-q", default="default", help="Queue name to purge")
@click.option("--api-url", default="http://localhost:8000", help="TQE API URL")
def dlq_purge(queue: str, api_url: str) -> None:
    """Purge all dead letters from queue."""
    from tqe.client import TQEClient

    async def _run() -> None:
        async with TQEClient(base_url=api_url) as client:
            res = await client.purge_dlq(queue=queue)
            click.echo(f"Purged {res.get('purged_count', 0)} jobs from DLQ.")

    asyncio.run(_run())


@main.command()
@click.option("--api-url", default="http://localhost:8000", help="TQE API URL")
def stats(api_url: str) -> None:
    """Display real-time snapshot metrics."""
    from tqe.client import TQEClient

    async def _run() -> None:
        async with TQEClient(base_url=api_url) as client:
            data = await client.get_stats_snapshot()
            click.echo(json.dumps(data, indent=2))

    asyncio.run(_run())


if __name__ == "__main__":
    main()
