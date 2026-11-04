# TQE System Architecture & Design Specification

This document details the architectural decisions, data models, state machines, and trade-offs of the Distributed Task Queue Engine (TQE).

---

## 1. Architectural Decisions Matrix

| Topic | Chosen Design | Evaluated Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| **Atomic Engine** | Custom Redis atomic Lua scripts | Celery, RQ, arq, Huey | Third-party queue frameworks introduce complex abstractions, lack strict float64 priority guarantees, and do not provide atomic multi-step state transitions natively fenced by lease tokens. |
| **Priority Scheduling** | Double-precision float64 encoding: $P \times 10^{14} + \text{timestamp}$ | Multiple ZSETs per queue, Lexicographical sorting | Multiple ZSETs require multiple round-trips and complex cross-priority batch claims. Exact float64 score packing guarantees strict priority levels (0–9) and exact FIFO order within each level with zero loss of precision in IEEE 754. |
| **Worker Database Decoupling** | Workers touch Redis only; Persister asynchronously writes to PostgreSQL | Direct database writes from workers | 50+ concurrent workers opening database connection pools cause database connection exhaustion, latency spikes, and severe lock contention during bursts. |
| **Delivery Semantics** | At-least-once delivery with fenced lease tokens | At-most-once (fire and forget), 2PC distributed transactions | Network partitions and worker crashes inevitably occur. Leases guarantee eventual redelivery. Lease token fencing prevents zombie workers from overwriting newer attempts. |
| **Disaster Recovery** | Dual-write submit (Postgres first, Redis second) + Reconciler | Redis persistence only (RDB/AOF), write-back caching | In the catastrophic event of a Redis crash, reboot, or memory flush, the durable Postgres queue table acts as the system of record. The Reconciler re-enqueues missing jobs with preserved versions. |
| **Metrics Telemetry** | Per-second Redis HASH buckets with histogram buckets | Prometheus pushgateway, direct database queries | In-flight Redis metrics provide sub-millisecond telemetry reads and fixed-bucket latency histograms without requiring external scrapers or expensive database table scans. |

---

## 2. High-Level System Architecture

```mermaid
flowchart TD
    Client["Client / SDK / CLI"] -->|HTTP / JSON| API["FastAPI API Server"]
    Dashboard["Streamlit Dashboard"] -->|Poll Snapshot (0.5s)| API

    subgraph Storage ["Persistent & In-Memory Storage"]
        Redis[("Redis In-Memory Engine<br/>• Ready ZSET<br/>• Processing ZSET<br/>• Delayed ZSET<br/>• DLQ ZSET<br/>• Job HASH<br/>• Events Stream")]
        Postgres[("PostgreSQL 16+<br/>• jobs table<br/>• job_events table<br/>• idempotency index")]
    end

    API -->|1. Submit Dual-Write| Postgres
    API -->|2. Atomic Enqueue Lua| Redis
    API -->|Read Fresh State| Redis
    API -.->|Fallback Read| Postgres

    subgraph Fleet ["Worker Fleet (50+ Processes)"]
        W1["Worker 01<br/>concurrency=20"]
        W2["Worker 02<br/>concurrency=20"]
        WN["Worker N<br/>concurrency=20"]
    end

    W1 <-->|Claim / Heartbeat / Ack / Nack Lua| Redis
    W2 <-->|Claim / Heartbeat / Ack / Nack Lua| Redis
    WN <-->|Claim / Heartbeat / Ack / Nack Lua| Redis

    subgraph Orchestration ["Background Control Services"]
        Scheduler["Scheduler Process (Leader Elected)<br/>• Promoter (Delayed -> Ready)<br/>• Reaper (Expired Leases -> Ready/DLQ)<br/>• Reconciler (Postgres -> Redis)<br/>• Metrics Pruner"]
        Persister["Persister Process<br/>• Consumes tqe:events Stream<br/>• Batch updates Postgres<br/>• Version check for idempotency"]
    end

    Scheduler <-->|Promote / Reap / Reconcile| Redis
    Scheduler -.->|Reconcile Missing| Postgres
    Persister <-->|XREADGROUP / XACK| Redis
    Persister -->|Batch Writes| Postgres
```

---

## 3. Queue State Machine & Invariant Guarantees

Every job in TQE transitions through a strictly defined finite state machine.

### State Transitions

```mermaid
stateDiagram-v2
    [*] --> Queued: Enqueued (delay=0)
    [*] --> Delayed: Enqueued (delay > 0 or run_at)
    Delayed --> Queued: Promoter (now >= ready_at)
    Queued --> Running: Worker Claim (Lease Issued)
    Running --> Queued: Worker Graceful Release (attempts preserved)
    Running --> Queued: Reaper Reclaim (lease expired, attempts < max)
    Running --> Queued: Nack Retry with Backoff
    Running --> Completed: Worker Ack (Success)
    Running --> DeadLetter: Nack Non-Retryable Error
    Running --> DeadLetter: Reaper Reclaim (attempts >= max)
    Running --> DeadLetter: Nack Retry Exhausted (attempts >= max)
    Queued --> Cancelled: Cooperative Cancel
    Delayed --> Cancelled: Cooperative Cancel
    Running --> Cancelled: Cooperative Cancel (via heartbeat)
    DeadLetter --> Queued: DLQ Requeue (attempts reset)
    Completed --> [*]: TTL Expiry
    Cancelled --> [*]: TTL Expiry
    DeadLetter --> [*]: DLQ Purge
```

### The Invariant Rule
> **Mutual Exclusion Invariant:** A job is present in **at most one** of the four active sets (`ready`, `delayed`, `processing`, `dlq`) at any point in time. Terminal jobs (`completed`, `cancelled`) are present in **zero** active sets and reside only in the hash store with a defined TTL.

This invariant is enforced atomically inside Redis through Lua scripting. The `QueueInvariantChecker` continuously validates pairwise set intersections:
$$\text{ready} \cap \text{delayed} = \emptyset, \quad \text{ready} \cap \text{processing} = \emptyset, \quad \dots$$

---

## 4. Priority Score Encoding Mathematical Proof

TQE implements strict priority scheduling (0 highest to 9 lowest) and first-in-first-out (FIFO) ordering within each priority class.

### The Problem
Redis Sorted Sets (ZSET) store scores as IEEE 754 double-precision 64-bit floating point numbers. An IEEE 754 float64 has **53 bits of significand precision**, meaning integers up to $2^{53} - 1 = 9,007,199,254,740,991 \approx 9.007 \times 10^{15}$ are represented with zero loss of precision.

### The Encoding Formula
Let $P \in [0, 9]$ be the job priority, and $T \in [0, 10^{12}]$ be the millisecond UNIX timestamp:
$$\text{score}(P, T) = P \times 10^{14} + T$$

### Precision Boundary Proof
- Maximum priority: $P = 9$
- Maximum timestamp: $T = 999,999,999,999$ (year 2001 to year 2033+)
- Maximum possible score:
  $$\text{score}_{\text{max}} = 9 \times 10^{14} + 10^{12} = 901,000,000,000,000$$
- Comparing to float64 safe integer limit:
  $$\text{score}_{\text{max}} = 9.01 \times 10^{14} < 2^{53} \approx 9.007 \times 10^{15}$$
Because $\text{score}_{\text{max}}$ is nearly an order of magnitude smaller than $2^{53}$, **every single integer increment of 1 millisecond produces a strictly distinct float64 value**. There is zero precision loss, zero rounding collision, and strict ordering is mathematically guaranteed.

---

## 5. Delivery Semantics & Lease Fencing

TQE guarantees **at-least-once** delivery for all registered tasks.

### 1. Fenced Lease Tokens
When a worker claims a job from the ready queue via `claim.lua`:
1. A unique UUID `lease_token` is generated and assigned to the job.
2. The job's `attempts` counter is atomically incremented.
3. The job is placed in `tqe:queue:{q}:processing` scored by `now_ms + lease_duration_ms`.

Every mutating operation (`ack`, `nack`, `extend_lease`) requires both `job_id` and `lease_token`. If a worker becomes slow, network-partitioned, or undergoes a long garbage collection pause, its lease will expire. Once the reaper reclaims the job, a new lease token is issued. When the stale worker wakes up, its `ack` or `extend_lease` will be rejected by the fenced token check.

### 2. Cooperative Cancellation
When a job is cancelled via `POST /api/v1/jobs/{id}/cancel` while running:
- The job's `cancel_requested` flag is set in Redis.
- During periodic lease renewal (every 2 seconds), the worker inspects the response from `extend_lease.lua`.
- If `cancel_requested == 1` or the lease is lost, the worker cancels the local `asyncio.Task` cooperatively.

### 3. Graceful Shutdown & Attempt Preservation
When a worker receives `SIGINT` or `SIGTERM`:
- It immediately stops claiming new jobs.
- It awaits existing in-flight jobs up to a configured grace period (default 5.0s).
- Any job that cannot finish within the grace period is released via `release.lua`:
  - The job's `attempts` counter is decremented back.
  - The job is returned to the `ready` queue with its original priority.
  - Worker shutdowns never burn task attempts!

---

## 6. Disaster Recovery & Reconciler

### Dual-Write Architecture
1. **Submission Phase:** The API inserts the job record into PostgreSQL inside a durable transaction.
2. **Redis Ingestion:** Immediately following PostgreSQL commit, the job is enqueued to Redis via `enqueue.lua`.
3. If Redis fails or is temporarily unreachable, the job row remains in PostgreSQL with status `queued`.
4. **Reconciler Service:** Running inside the leader scheduler, the Reconciler periodically queries PostgreSQL for jobs in `queued` or `running` state whose `enqueued_at` is older than a grace threshold and that are absent from Redis. It automatically restores them into Redis with their persisted version.

---

## 7. Trade-offs & Limitations

### 1. Strict Priority Starvation
- **Trade-off:** Strict priority guarantees that a priority 0 job will always execute before a priority 1 job.
- **Risk:** Under continuous high-volume submission of priority 0 tasks, low-priority tasks (e.g. priority 9) may experience queue starvation.
- **Mitigation:** In production, queue segregation by priority or weighted fair queueing (WFQ) can be applied if starvation is a concern.

### 2. Single Redis Primary vs Redis Cluster
- **Design:** TQE relies on atomic multi-key Lua scripts (`claim`, `ack`, `reap_expired`) that access queue ZSETs and job hashes.
- **Constraint:** In Redis Cluster, multi-key operations require all keys to reside in the same hash slot via hash tags (e.g., `{queue:default}:ready`).
- **Choice:** TQE defaults to a single Redis primary backed by asynchronous replication or Redis Sentinel. A single primary easily sustains over 30,000 jobs/min.
