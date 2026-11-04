"""HTTP Client SDK for interacting with TQE API."""

from typing import Any

import httpx

from tqe.models import Job


class TQEClient:
    """Async HTTP Client for TQE REST API."""

    def __init__(self, base_url: str = "http://localhost:8000", timeout: float = 10.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.client = httpx.AsyncClient(base_url=self.base_url, timeout=timeout)

    async def __aenter__(self) -> "TQEClient":
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        await self.close()

    async def close(self) -> None:
        """Close underlying HTTP client."""
        await self.client.aclose()

    async def health(self) -> dict[str, Any]:
        """Check liveness."""
        resp = await self.client.get("/healthz")
        resp.raise_for_status()
        return resp.json()

    async def ready(self) -> dict[str, Any]:
        """Check readiness."""
        resp = await self.client.get("/readyz")
        resp.raise_for_status()
        return resp.json()

    async def submit_job(
        self,
        task: str,
        payload: dict[str, Any] | None = None,
        queue: str = "default",
        priority: int = 5,
        max_attempts: int = 3,
        timeout_seconds: float = 60.0,
        delay_seconds: float = 0.0,
        idempotency_key: str | None = None,
    ) -> Job:
        """Submit a single job."""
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
        """Submit a batch of up to 1000 jobs."""
        resp = await self.client.post("/api/v1/jobs/batch", json={"jobs": jobs_data})
        resp.raise_for_status()
        return [Job.model_validate(item) for item in resp.json()]

    async def get_job(self, job_id: str) -> dict[str, Any]:
        """Fetch job details with event timeline."""
        resp = await self.client.get(f"/api/v1/jobs/{job_id}")
        resp.raise_for_status()
        return resp.json()

    async def list_jobs(
        self,
        queue: str | None = None,
        status: str | None = None,
        task: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        """List jobs with pagination and filters."""
        params: dict[str, Any] = {"limit": limit, "offset": offset}
        if queue:
            params["queue"] = queue
        if status:
            params["status"] = status
        if task:
            params["task"] = task
        resp = await self.client.get("/api/v1/jobs", params=params)
        resp.raise_for_status()
        return resp.json()

    async def cancel_job(self, job_id: str) -> dict[str, Any]:
        """Cancel a job."""
        resp = await self.client.post(f"/api/v1/jobs/{job_id}/cancel")
        resp.raise_for_status()
        return resp.json()

    async def retry_job(self, job_id: str) -> dict[str, Any]:
        """Retry a failed or dead-letter job."""
        resp = await self.client.post(f"/api/v1/jobs/{job_id}/retry")
        resp.raise_for_status()
        return resp.json()

    async def list_queues(self) -> list[dict[str, Any]]:
        """List all queues and state counts."""
        resp = await self.client.get("/api/v1/queues")
        resp.raise_for_status()
        return resp.json()

    async def list_workers(self) -> list[dict[str, Any]]:
        """List active workers."""
        resp = await self.client.get("/api/v1/workers")
        resp.raise_for_status()
        return resp.json()

    async def list_dlq(self, queue: str = "default", limit: int = 50) -> list[dict[str, Any]]:
        """List jobs in DLQ."""
        resp = await self.client.get("/api/v1/dlq", params={"queue": queue, "limit": limit})
        resp.raise_for_status()
        return resp.json()

    async def requeue_dlq(
        self, queue: str = "default", job_id: str | None = None, limit: int = 100
    ) -> dict[str, Any]:
        """Requeue dead letters."""
        data = {"queue": queue, "job_id": job_id, "limit": limit}
        resp = await self.client.post("/api/v1/dlq/requeue", json=data)
        resp.raise_for_status()
        return resp.json()

    async def purge_dlq(self, queue: str = "default") -> dict[str, Any]:
        """Purge dead letters."""
        resp = await self.client.delete("/api/v1/dlq", params={"queue": queue})
        resp.raise_for_status()
        return resp.json()

    async def get_stats_snapshot(self) -> dict[str, Any]:
        """Get real-time system metrics snapshot."""
        resp = await self.client.get("/api/v1/stats/snapshot")
        resp.raise_for_status()
        return resp.json()

    async def get_stats_timeseries(self, window_seconds: int = 60) -> dict[str, Any]:
        """Get metric timeseries."""
        resp = await self.client.get(
            "/api/v1/stats/timeseries", params={"window_seconds": window_seconds}
        )
        resp.raise_for_status()
        return resp.json()
