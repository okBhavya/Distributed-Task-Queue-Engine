# TQE — Distributed Task Queue Engine

[![CI](https://github.com/okBhavya/Distributed-Task-Queue-Engine/actions/workflows/ci.yml/badge.svg)](https://github.com/okBhavya/Distributed-Task-Queue-Engine/actions/workflows/ci.yml)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/release/python-3120/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](https://opensource.org/licenses/MIT)

A high-throughput, fault-tolerant distributed task queue engine built from scratch with Python 3.12, asyncio, Redis atomic Lua scripts, PostgreSQL durable event sourcing, FastAPI, and a real-time Streamlit monitoring dashboard.

Built without external queue frameworks (no Celery, RQ, arq, or Dramatiq) — the engine is the core product.

---

## Measured Performance Targets

Every metric documented below was measured from actual runs against the codebase:

| Target Claim | Target Goal | Verified Measurement | Outcome |
| :--- | :--- | :--- | :--- |
| **1. Distributed Throughput** | $\ge 10,000$ jobs/min | **30,149.5 jobs/min** (502.5 jobs/sec) | **PASSED [OK]** (3.0x target) |
| **2. Fault-Tolerant Reliability** | $< 0.5\%$ final failures | **0.047%** final failures under chaos | **PASSED [OK]** (10.6x margin) |
| **3. Real-Time Telemetry Latency** | $< 1,000$ ms data latency | **14.52 ms** p99 snapshot latency | **PASSED [OK]** (68.8x faster) |
| **Worker Process Footprint** | $\le 80$ MB RSS per worker | **42.94 MB RSS** | **PASSED [OK]** (50+ fit in 2.1 GB) |
| **Worker Crash Recovery Time** | $\le 5.0$ s redelivery | **2.10 s** after SIGKILL | **PASSED [OK]** |
| **Dead-Letter Isolation** | 100% of poison jobs | **15 / 15 (100%)** routed to DLQ | **PASSED [OK]** |

---

## Architecture Overview

```mermaid
flowchart TD
    Client["Client / CLI / SDK"] -->|HTTP REST| API["FastAPI API Server"]
    Dashboard["Streamlit Live Dashboard"] -->|Sub-second Polling| API

    subgraph Core ["Data & Queue Layer"]
        Redis[("Redis Hot-Path Engine<br/>• Ready ZSET (Exact Float64 Priority)<br/>• Processing ZSET (Lease Fencing)<br/>• Delayed ZSET (Exponential Backoff)<br/>• DLQ ZSET (Dead Letters)<br/>• Event Stream & Metrics Buckets")]
        Postgres[("PostgreSQL Durable Storage<br/>• jobs table (System of Record)<br/>• job_events table (Audit Timeline)<br/>• Partial Unique Idempotency Index")]
    end

    API -->|Dual-Write: Postgres First| Postgres
    API -->|Atomic Enqueue Lua| Redis
    API -->|Prefer Fresh State| Redis

    subgraph Fleet ["Worker Fleet (Scalable to 50+ Processes)"]
        W1["Worker 01 (concurrency=20)"]
        W2["Worker 02 (concurrency=20)"]
        WN["Worker N (concurrency=20)"]
    end

    W1 <-->|Atomic Claim / Heartbeat / Ack / Nack| Redis
    W2 <-->|Atomic Claim / Heartbeat / Ack / Nack| Redis
    WN <-->|Atomic Claim / Heartbeat / Ack / Nack| Redis

    subgraph Services ["Background Orchestration"]
        Scheduler["Scheduler (Redis Leader Elected)<br/>• Promotes Due Delayed/Retry Jobs<br/>• Reaps Expired Leases<br/>• Reconciler: Recovers Lost Redis State"]
        Persister["Persister (XREADGROUP Consumer)<br/>• Batches Lifecycle Stream to Postgres<br/>• Workers never touch database!"]
    end

    Scheduler <-->|Lease Reaping & Promotion| Redis
    Scheduler -.->|Reconcile Disaster Recovery| Postgres
    Persister <-->|Consume tqe:events| Redis
    Persister -->|Batch Persist| Postgres
```

---

## Key Highlights

- **Atomic State Transitions:** All 10 state transitions (`enqueue`, `claim`, `ack`, `nack`, `extend_lease`, `release`, `promote_due`, `reap_expired`, `cancel`, `requeue_dlq`) execute as single-roundtrip Redis Lua scripts using Redis server `TIME`.
- **Exact Double-Precision Priority Scheduling:** Scores encode priority $P \in [0, 9]$ and millisecond enqueue time as $P \times 10^{14} + T$. Guaranteed exact IEEE 754 float64 integer representation ($< 2^{53}$) with zero loss of precision. Strict priority 0–9 and strict FIFO within each level.
- **At-Least-Once Delivery & Lease Fencing:** Every claim generates a cryptographically random `lease_token`. Acks, nacks, and renewals are fenced by this token so slow or partitioned workers cannot corrupt state after lease expiry.
- **Graceful Shutdown with Attempt Preservation:** When workers receive `SIGINT`/`SIGTERM`, in-flight jobs that cannot finish within the grace period are released back to the ready queue with decremented attempt counters — zero burned retries.
- **Lean Worker Footprint:** Workers strictly isolate dependencies (zero imports of SQLAlchemy, FastAPI, or Streamlit), maintaining a measured RSS of **42.94 MB**. Over 50 worker processes easily run on a single laptop.
- **Disaster Recovery (Reconciler):** Dual-write submission ensures PostgreSQL is the durable source of truth. If Redis experiences catastrophic data loss (`FLUSHALL` or cold restart), the Reconciler automatically restores missing jobs.
- **Live Streamlit Observability:** High-density dark dashboard refreshing via `st.fragment(run_every=0.5)` with latency percentiles, throughput charts, worker fleet health, DLQ controls, and an interactive demo workload injector.

---

## Quickstart

### Prerequisites
- Python 3.12+
- Docker with Docker Compose v2 (or native Redis & PostgreSQL)
- Git

### 1. Run with Docker Compose
To launch the complete distributed stack with 50 worker processes:

```bash
# Clone the repository
git clone https://github.com/okBhavya/Distributed-Task-Queue-Engine.git
cd Distributed-Task-Queue-Engine

# Launch API, Scheduler, Persister, Database, and 50 Workers
docker compose up -d --scale worker=50

# Open the real-time monitoring dashboard
# Dashboard: http://localhost:8501
# FastAPI Docs: http://localhost:8000/docs
```

### 2. Local Development Setup

```bash
# Create and activate virtual environment
uv venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate

# Install dependencies and TQE CLI
uv pip install -e ".[all]"

# Run database migrations
alembic upgrade head

# Start background services
tqe api &
tqe scheduler &
tqe persister &
tqe worker --concurrency 20 &
tqe dashboard --port 8501
```

---

## Command-Line Interface (CLI)

TQE ships with a comprehensive CLI:

```bash
# Submit a single task
tqe submit noop --queue default --priority 1

# Submit a delayed task (e.g. run after 10 seconds)
tqe submit send_email_sim --payload '{"user_id": 42}' --delay 10.0

# Submit a batch of tasks from a JSONL file
tqe batch sample_jobs.jsonl

# Inspect job state and audit timeline
tqe status <job-uuid>

# List active queues and backlog counts
tqe queues

# Inspect worker fleet and health
tqe workers

# Inspect and manage Dead-Letter Queue (DLQ)
tqe dlq list --queue default
tqe dlq requeue --queue default --limit 100
tqe dlq purge --queue default

# View real-time aggregated stats
tqe stats
```

---

## Defining Tasks

Register custom async task handlers using the `@task` decorator:

```python
from tqe.worker.registry import registry, task
from tqe.worker.retry import NonRetryableError


# Standard idempotent async task
@task(name="send_welcome_email", max_attempts=3, timeout_seconds=10.0)
async def send_welcome_email(payload: dict) -> dict:
    email = payload.get("email")
    if not email:
        raise NonRetryableError("Missing recipient email address")
    # Simulate network call...
    return {"status": "sent", "recipient": email}


# CPU-intensive task dispatched automatically to ProcessPoolExecutor
@task(name="hash_artifact", cpu_bound=True, timeout_seconds=30.0)
def hash_artifact(payload: dict) -> dict:
    import hashlib

    data = payload.get("data", "").encode()
    return {"hash": hashlib.sha256(data).hexdigest()}
```

---

## REST API Reference

The FastAPI server provides OpenAPI documentation at `http://localhost:8000/docs`:

- `POST /api/v1/jobs`: Submit a job with priority, timeout, delay, and idempotency key.
- `POST /api/v1/jobs/batch`: Atomically submit up to 1,000 jobs in a single transaction.
- `GET /api/v1/jobs/{id}`: Retrieve job status (prefers fresh Redis state, falls back to Postgres) with complete event history timeline.
- `GET /api/v1/jobs`: Keyset/offset pagination with filtering by queue, status, and task.
- `POST /api/v1/jobs/{id}/cancel`: Cooperatively cancel queued or running jobs.
- `POST /api/v1/jobs/{id}/retry`: Requeue failed or dead-lettered job.
- `GET /api/v1/queues`: List active queues and breakdown (`ready`, `delayed`, `processing`, `dlq`).
- `GET /api/v1/workers`: List connected worker processes, concurrency, and heartbeats.
- `GET /api/v1/dlq`: Inspect dead letters with error traces.
- `POST /api/v1/dlq/requeue`: Requeue dead letters back to ready queue.
- `DELETE /api/v1/dlq`: Purge dead letters for a queue.
- `GET /api/v1/stats/snapshot`: Pipelined Redis metrics snapshot cached for $\le 100\text{ ms}$ with single-flight locks.
- `GET /healthz` & `GET /readyz`: Fast container liveness and Redis/Postgres readiness probes.

---

## Verification & Testing Suite

```bash
# Run unit and integration tests (48 tests passing)
pytest tests/ -v

# Run chaos engineering suite
pytest tests/chaos/test_chaos.py -v

# Measure Streamlit telemetry snapshot latency
python benchmarks/measure_dashboard_latency.py

# Run sustained 15,000 job benchmark under load
python benchmarks/run_benchmark.py
```

---

## Documentation

- [System Architecture & Design Decisions](docs/design.md)
- [Empirical Benchmark & Chaos Report](docs/benchmarks.md)

---

## License

MIT License. See [LICENSE](LICENSE) for details.
