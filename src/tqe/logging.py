import json
import logging
import sys
from contextvars import ContextVar
from typing import Any

current_job_id: ContextVar[str | None] = ContextVar("current_job_id", default=None)
current_worker_id: ContextVar[str | None] = ContextVar("current_worker_id", default=None)
current_attempt: ContextVar[int | None] = ContextVar("current_attempt", default=None)


class JSONFormatter(logging.Formatter):
    """Outputs log records formatted as single-line JSON objects."""

    def format(self, record: logging.LogRecord) -> str:
        log_data: dict[str, Any] = {
            "timestamp": self.formatTime(record, self.datefmt),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        job_id = getattr(record, "job_id", None) or current_job_id.get()
        if job_id:
            log_data["job_id"] = job_id

        worker_id = getattr(record, "worker_id", None) or current_worker_id.get()
        if worker_id:
            log_data["worker_id"] = worker_id

        attempt = getattr(record, "attempt", None) or current_attempt.get()
        if attempt is not None:
            log_data["attempt"] = attempt

        if record.exc_info:
            log_data["exc_info"] = self.formatException(record.exc_info)

        return json.dumps(log_data)


class TextFormatter(logging.Formatter):
    """Outputs human-readable text logs with context variables."""

    def format(self, record: logging.LogRecord) -> str:
        job_id = getattr(record, "job_id", None) or current_job_id.get()
        worker_id = getattr(record, "worker_id", None) or current_worker_id.get()
        attempt = getattr(record, "attempt", None) or current_attempt.get()

        ctx_parts = []
        if worker_id:
            ctx_parts.append(f"worker={worker_id}")
        if job_id:
            ctx_parts.append(f"job={job_id}")
        if attempt is not None:
            ctx_parts.append(f"attempt={attempt}")

        ctx_str = f" [{', '.join(ctx_parts)}]" if ctx_parts else ""
        record.msg = f"{record.msg}{ctx_str}"
        return super().format(record)


def configure_logging(level: str = "INFO", log_format: str = "text") -> None:
    """Configures root logger with text or JSON formatting."""
    root = logging.getLogger()
    root.setLevel(level.upper())
    root.handlers.clear()

    handler = logging.StreamHandler(sys.stdout)
    if log_format.lower() == "json":
        handler.setFormatter(JSONFormatter())
    else:
        fmt = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
        handler.setFormatter(TextFormatter(fmt=fmt, datefmt="%Y-%m-%d %H:%M:%S"))

    root.addHandler(handler)
