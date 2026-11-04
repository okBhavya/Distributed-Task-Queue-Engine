from tqe.config import Settings
from tqe.models import Job, JobStatus


def test_settings_load() -> None:
    settings = Settings(worker_concurrency=10, worker_queues=["high", "default"])
    assert settings.worker_concurrency == 10
    assert settings.worker_queues == ["high", "default"]


def test_job_model_defaults() -> None:
    job = Job(task="sample.task")
    assert job.status == JobStatus.QUEUED
    assert job.priority == 4
    assert job.max_attempts == 3
    assert job.id is not None
    assert job.version == 1
