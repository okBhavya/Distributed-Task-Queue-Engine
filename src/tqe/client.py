from typing import Any

import httpx

from tqe.models import Job


class TQEClient:
    """HTTP Client for interacting with the TQE API."""

    def __init__(self, base_url: str = "http://localhost:8000") -> None:
        self.base_url = base_url.rstrip("/")
        self.client = httpx.AsyncClient(base_url=self.base_url, timeout=10.0)

    async def submit_job(
        self,
        task: str,
        payload: dict[str, Any] | None = None,
        queue: str = "default",
        priority: int = 4,
        max_attempts: int = 3,
        timeout_seconds: float = 60.0,
        delay_seconds: float = 0.0,
        idempotency_key: str | None = None,
    ) -> Job:
        data: dict[str, Any] = {
            "task": task,
            "payload": payload or {},
            "queue": queue,
            "priority": priority,
            "max_attempts": max_attempts,
            "timeout_seconds": timeout_seconds,
            "delay_seconds": delay_seconds,
            "idempotency_key": idempotency_key,
        }
        resp = await self.client.post("/api/v1/jobs", json=data)
        resp.raise_for_status()
        return Job.model_validate(resp.json())

    async def submit_batch(self, jobs_data: list[dict[str, Any]]) -> list[Job]:
        resp = await self.client.post("/api/v1/jobs/batch", json=jobs_data)
        resp.raise_for_status()
        return [Job.model_validate(item) for item in resp.json()]

    async def get_job(self, job_id: str) -> dict[str, Any]:
        resp = await self.client.get(f"/api/v1/jobs/{job_id}")
        resp.raise_for_status()
        return resp.json()

    async def cancel_job(self, job_id: str) -> dict[str, Any]:
        resp = await self.client.post(f"/api/v1/jobs/{job_id}/cancel")
        resp.raise_for_status()
        return resp.json()

    async def close(self) -> None:
        await self.client.aclose()
