import asyncio

import click

from tqe.config import settings
from tqe.logging import configure_logging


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
def migrate() -> None:
    """Run database migrations."""
    import subprocess
    import sys

    cmd = [sys.executable, "-m", "alembic", "upgrade", "head"]
    subprocess.check_call(cmd)


if __name__ == "__main__":
    main()
