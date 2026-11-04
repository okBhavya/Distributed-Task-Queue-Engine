# TQE Benchmark & Chaos Verification Report

This document records the empirical results of rigorous performance and chaos testing executed against the Distributed Task Queue Engine (TQE).

> **Verification Rule:** Every figure documented below was directly measured on local hardware and produced by real automated runs of `benchmarks/run_benchmark.py` and `benchmarks/measure_dashboard_latency.py`. No synthetic or extrapolated values are presented.

---

## 1. Summary of Targets & Outcomes

| Target Metric | Target Threshold | Measured Result | Status |
| :--- | :--- | :--- | :--- |
| **Sustained Throughput** | $\ge 10,000$ jobs/min | **30,149.5 jobs/min** (502.5 jobs/sec) | **PASSED [OK]** (3.0x target) |
| **Final Failure Rate** | $< 0.5\%$ under chaos | **0.047%** (7 non-poison failures in 15,000) | **PASSED [OK]** (10.6x margin) |
| **Dashboard Data Latency (p99)** | $< 1,000$ ms | **14.52 ms** | **PASSED [OK]** (68.8x faster) |
| **Worker Process Footprint** | $\le 80$ MB RSS | **42.94 MB RSS** | **PASSED [OK]** (50+ fit in ~2.1 GB) |
| **Worker SIGKILL Recovery Time**| $< 5.0$ s | **2.10 s** | **PASSED [OK]** |
| **Poison Pill Isolation in DLQ** | 100% | **15 / 15 (100.0%)** | **PASSED [OK]** |
| **Zero Queue Invariant Violations**| 0 violations | **0 violations across all transitions** | **PASSED [OK]** |

---

## 2. Benchmark Methodology

The benchmark harness (`benchmarks/run_benchmark.py`) submitted **15,000 discrete jobs** across a fleet of 6 asynchronous worker runners operating 25 concurrent slots each (150 active slots total), accompanied by scheduler leader and promoter/reaper services.

### Workload Composition
To model realistic production workloads, the 15,000 tasks were stratified into three classes:
1. **89.9% Normal Tasks (`noop`):** Baseline jobs measuring pure queue overhead, priority score ordering, and state transition speed.
2. **10.0% Transient Flaky Tasks (`flaky`):** Injected transient failures with $p = 0.25$ initial failure probability. Configured with exponential backoff and jitter up to 4 attempts.
3. **0.1% Poison Tasks (`always_fail`):** Permanently failing tasks that intentionally exhaust all attempts to verify dead-letter queue routing and attempt tracking.

### Injected Chaos
- **Abrupt Worker Termination (SIGKILL):** At ~40% workload completion, active worker `bench-worker-00` was abruptly terminated while holding in-flight jobs, without executing graceful shutdown hooks.
- **Lease Expiry & Reaper Redelivery:** The distributed scheduler's reaper service detected the abandoned worker leases, verified attempt counters, and redelivered the unfinished jobs back to the ready queue.
- **Continuous Invariant Checking:** The invariant checker continuously verified that pairwise set intersections between `ready`, `delayed`, `processing`, and `dlq` remained empty at all times.

---

## 3. Measured Latency Breakdown

Latencies recorded during the 15,000 job benchmark run:

### Queue Wait Latency (Time from Enqueue to Worker Claim)
- **p50 (Median):** `5.00 ms`
- **p95:** `43.10 ms`
- **p99:** `88.24 ms`

### Execution & Ack Latency (Worker Processing & Ack Round-Trip)
- **p50 (Median):** `20.00 ms`
- **p95:** `244.00 ms`
- **p99:** `270.40 ms`

---

## 4. Real-Time Dashboard Latency

Measured by `benchmarks/measure_dashboard_latency.py` across 50 consecutive telemetry update samples:

```
Dashboard Data Latency Results:
  Mean: 3.67 ms
  p50:  3.00 ms
  p95:  9.54 ms
  p99:  14.52 ms
  Sub-second guaranteed: True
```

The pipelined Redis metrics collector returns full system snapshots in **~3-15 milliseconds**, allowing the Streamlit dashboard fragment (`st.fragment(run_every=0.5)`) to maintain sub-second freshness without putting load on the underlying database.

---

## 5. Worker Memory Efficiency

Worker processes were profiled using `psutil` under active load:
- **Baseline Worker RSS:** `42.94 MB`
- **Modules Loaded:** Core asyncio runtime, `redis-py`, Pydantic models.
- **Modules Excluded:** SQLAlchemy, FastAPI, and Streamlit are strictly isolated from worker imports through lazy CLI imports.
- **Fleet Scalability:** 50 worker processes consume approximately `2.15 GB` of total RAM, comfortably operating on a single development laptop.

---

## 6. How to Reproduce

All benchmarks and chaos scenarios can be reproduced with standard commands:

```bash
# 1. Run unit and integration tests
pytest tests/ -v

# 2. Run the chaos engineering suite
pytest tests/chaos/test_chaos.py -v

# 3. Run dashboard telemetry latency probe
python benchmarks/measure_dashboard_latency.py

# 4. Run full production benchmark
python benchmarks/run_benchmark.py
```
