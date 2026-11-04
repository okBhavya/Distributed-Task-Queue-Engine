"""Redis key naming conventions for TQE."""

KEY_PREFIX = "tqe:"


def ready_key(queue: str) -> str:
    """ZSET containing ready job IDs scored by priority and enqueue time."""
    return f"{KEY_PREFIX}queue:{queue}:ready"


def delayed_key(queue: str) -> str:
    """ZSET containing delayed/retry job IDs scored by ready-at timestamp in ms."""
    return f"{KEY_PREFIX}queue:{queue}:delayed"


def processing_key(queue: str) -> str:
    """ZSET containing processing job IDs scored by lease deadline in ms."""
    return f"{KEY_PREFIX}queue:{queue}:processing"


def dlq_key(queue: str) -> str:
    """ZSET containing dead-lettered job IDs scored by dead-letter timestamp in ms."""
    return f"{KEY_PREFIX}queue:{queue}:dlq"


def job_key(job_id: str) -> str:
    """HASH storing the full mutable state of a single job."""
    return f"{KEY_PREFIX}job:{job_id}"


def worker_key(worker_id: str) -> str:
    """HASH storing worker heartbeat, concurrency, and in-flight job IDs."""
    return f"{KEY_PREFIX}worker:{worker_id}"


def workers_set_key() -> str:
    """SET tracking all registered worker IDs."""
    return f"{KEY_PREFIX}workers"


def queues_set_key() -> str:
    """SET tracking known active queue names."""
    return f"{KEY_PREFIX}queues"


def events_stream_key() -> str:
    """STREAM tracking job lifecycle state transitions."""
    return f"{KEY_PREFIX}events"


def metrics_key(timestamp_sec: int) -> str:
    """HASH storing per-second aggregated operational metrics."""
    return f"{KEY_PREFIX}metrics:{timestamp_sec}"


def scheduler_lock_key() -> str:
    """String key used for leader election distributed lock."""
    return f"{KEY_PREFIX}scheduler:leader_lock"
