import pytest

from tqe.config import Settings
from tqe.worker.registry import TaskRegistry, task
from tqe.worker.retry import calculate_backoff_ms
from tqe.worker.runner import WorkerRunner


def test_calculate_backoff_bounds() -> None:
    assert calculate_backoff_ms(0) == 0
    assert calculate_backoff_ms(-1) == 0

    # Large exponent doesn't overflow
    backoff = calculate_backoff_ms(50, base_backoff_ms=1000, max_backoff_ms=60000)
    assert 0 <= backoff <= 60000

    # Bounds check
    for attempt in range(1, 10):
        b = calculate_backoff_ms(attempt, base_backoff_ms=100, max_backoff_ms=5000)
        assert 0 <= b <= 5000


def test_registry_operations() -> None:
    reg = TaskRegistry()

    @task(name="t1", registry=reg)
    def t1(p: dict) -> None:
        pass

    t_def = reg.get("t1")
    assert t_def is not None
    assert t_def.name == "t1"
    assert reg.get("nonexistent") is None
    assert reg.list_tasks() == ["t1"]


def test_worker_runner_concurrency_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("tqe.worker.runner.settings.worker_concurrency", 28)
    runner = WorkerRunner()
    assert runner.concurrency == 28

    explicit_runner = WorkerRunner(concurrency=12)
    assert explicit_runner.concurrency == 12

    with pytest.raises(ValueError, match="positive"):
        WorkerRunner(concurrency=0)


def test_settings_pool_and_timeout_defaults() -> None:
    cfg = Settings()
    assert cfg.db_pool_size == 10
    assert cfg.db_max_overflow == 20
    assert cfg.db_pool_timeout == 30.0
    assert cfg.redis_socket_timeout == 5.0
    assert cfg.redis_max_connections == 50
