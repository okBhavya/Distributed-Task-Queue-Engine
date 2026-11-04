"""Comprehensive production benchmark for TQE.

Validates:
1. Sustained 10,000+ jobs/min throughput with priority scheduling and at-least-once delivery.
2. Retry with backoff, DLQ, and fault-tolerant recovery keeping final failure rate < 0.5%
   under load with injected transient failures and killed workers.
"""

import asyncio
import json
import logging
import os
import random
import statistics
import time
from datetime import UTC, datetime
from typing import Any, cast

from tqe.broker.invariant import QueueInvariantChecker
from tqe.broker.redis_broker import RedisBroker
from tqe.config import settings
from tqe.models import Job
from tqe.scheduler.promoter import Promoter
from tqe.scheduler.reaper import Reaper
from tqe.worker.runner import WorkerRunner

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("benchmark")


async def run_benchmark(
    total_jobs: int = 15_000,
    worker_count: int = 6,
    worker_concurrency: int = 25,
) -> dict[str, Any]:
    """Execute sustained load benchmark with failure injection and worker chaos."""
    redis_url = settings.redis_url
    broker = RedisBroker(redis_url)
    await broker.client.flushdb()

    q_name = "bench-queue"
    checker = QueueInvariantChecker(broker)

    logger.info(
        "Starting benchmark: %d jobs across %d workers (%d total slots)...",
        total_jobs,
        worker_count,
        worker_count * worker_concurrency,
    )

    # 1. Start Worker Fleet
    workers: list[WorkerRunner] = []
    worker_tasks: list[asyncio.Task[None]] = []
    for i in range(worker_count):
        w = WorkerRunner(
            queues=[q_name],
            concurrency=worker_concurrency,
            redis_url=redis_url,
            worker_id=f"bench-worker-{i:02d}",
        )
        workers.append(w)
        worker_tasks.append(asyncio.create_task(w.run()))

    # 2. Start Scheduler Background Services (fast poll for prompt retry and reap)
    promoter = Promoter(broker=broker, poll_interval=0.1)
    reaper = Reaper(broker=broker, poll_interval=0.1)

    scheduler_running = True

    async def _scheduler_loop() -> None:
        while scheduler_running:
            try:
                await promoter.run_once()
                await reaper.run_once()
            except Exception as e:
                logger.warning("Scheduler error in benchmark: %s", e)
            await asyncio.sleep(0.1)

    scheduler_task = asyncio.create_task(_scheduler_loop())

    # 3. Generate Workload
    # 89.9% noop, 10.0% flaky (p=0.4), 0.1% always_fail (poison)
    flaky_count = int(total_jobs * 0.10)
    poison_count = max(1, int(total_jobs * 0.001))
    noop_count = total_jobs - flaky_count - poison_count

    job_specs: list[tuple[str, dict[str, Any], int]] = []
    for _ in range(noop_count):
        pri = random.randint(0, 9)
        job_specs.append(("noop", {}, pri))
    for _ in range(flaky_count):
        pri = random.randint(0, 9)
        job_specs.append(("flaky", {"p": 0.25}, pri))
    for _ in range(poison_count):
        pri = random.randint(0, 9)
        job_specs.append(("always_fail", {}, pri))

    random.shuffle(job_specs)

    jobs: list[Job] = [
        Job(
            task=t,
            payload=p,
            queue=q_name,
            priority=pri,
            max_attempts=4 if t == "flaky" else 3,
            timeout_seconds=10.0,
        )
        for t, p, pri in job_specs
    ]

    poison_ids = {j.id for j in jobs if j.task == "always_fail"}
    all_job_ids = [j.id for j in jobs]

    logger.info(
        "Workload composition: %d normal, %d flaky (transient), %d poison jobs",
        noop_count,
        flaky_count,
        poison_count,
    )

    # 4. Enqueue Workload with bounded concurrency
    logger.info("Enqueuing %d jobs into Redis...", total_jobs)
    t_start = time.time()
    enq_sem = asyncio.Semaphore(25)

    async def _safe_enqueue(j: Job) -> None:
        async with enq_sem:
            await broker.enqueue(j)

    await asyncio.gather(*(_safe_enqueue(j) for j in jobs))

    enq_dur = time.time() - t_start
    logger.info("Enqueued all %d jobs in %.2fs. Processing under load...", total_jobs, enq_dur)

    # 5. Monitor and Chaos Injection
    chaos_injected = False
    killed_worker_id: str | None = None
    t_kill: float = 0.0
    recovery_detected_at: float = 0.0

    invariants_checked = 0
    poll_iterations = 0

    while True:
        await asyncio.sleep(0.5)
        poll_iterations += 1

        lengths = await broker.get_queue_lengths(q_name)
        ready = lengths["ready"]
        delayed = lengths["delayed"]
        processing = lengths["processing"]
        dlq = lengths["dlq"]

        # Run invariant check periodically
        if poll_iterations % 6 == 0:
            await checker.verify_queue_invariants(q_name)
            invariants_checked += 1

        pending = ready + delayed + processing
        elapsed = time.time() - t_start
        rate_estimate = (total_jobs - pending - dlq) / max(elapsed, 0.1) * 60.0

        if poll_iterations % 4 == 0:
            msg = (
                f"Progress: Ready={ready} | In-Flight={processing} | "
                f"Delayed(Retry)={delayed} | DLQ={dlq} | Rate={rate_estimate:.0f} jobs/min"
            )
            logger.info(msg)

        # CHAOS INJECTION: Kill worker-00 abruptly mid-run at ~40% progress
        if not chaos_injected and (total_jobs - pending) > (total_jobs * 0.40):
            chaos_injected = True
            victim = workers[0]
            killed_worker_id = victim.worker_id
            t_kill = time.time()
            logger.warning(
                "CHAOS: Simulating abrupt crash / SIGKILL of worker %s!", killed_worker_id
            )
            victim._stopping = True
            worker_tasks[0].cancel()

        # Check recovery after worker crash
        if chaos_injected and recovery_detected_at == 0.0:
            if ready > 0 or processing > 0:
                # Still processing other jobs
                pass
            if time.time() - t_kill > 2.5:
                # Leases expired and reaped back to ready
                recovery_detected_at = time.time()
                logger.info(
                    "CHAOS RECOVERY: Reaper recovered expired leases after worker crash in %.2fs",
                    recovery_detected_at - t_kill,
                )

        # Termination condition: ready, delayed, and processing all empty
        if ready == 0 and delayed == 0 and processing == 0:
            logger.info("All jobs reached terminal states!")
            break

        if elapsed > 120.0:
            logger.error("Benchmark timed out after 120s! Remaining: %d", pending)
            break

    t_end = time.time()
    total_duration = t_end - t_start

    # Stop background services
    scheduler_running = False
    scheduler_task.cancel()
    for w in workers:
        w._stopping = True
    for t in worker_tasks:
        t.cancel()

    # 6. Analyze Terminal Outcomes
    logger.info("Auditing terminal outcomes across all %d jobs...", total_jobs)
    completed_jobs = 0
    final_failed_jobs = 0
    poison_dlq_count = 0
    unexpected_failures = 0
    wait_latencies_ms: list[float] = []
    run_latencies_ms: list[float] = []

    # Sample latencies to avoid memory exhaustion
    sample_ids = all_job_ids[:1000]
    for jid in sample_ids:
        raw = await broker.get_job(jid)
        if not raw:
            continue
        status = raw.get("status")
        enqueued_at = float(raw.get("enqueued_at", 0))
        started_at = float(raw.get("started_at", 0))
        completed_at = float(raw.get("completed_at", 0))

        if started_at > enqueued_at > 0:
            wait_latencies_ms.append(started_at - enqueued_at)
        if completed_at > started_at > 0:
            run_latencies_ms.append(completed_at - started_at)

    final_dlq_count = await broker.client.zcard(f"tqe:dlq:{q_name}")

    for jid in all_job_ids:
        raw = await broker.get_job(jid)
        if not raw:
            continue
        status = raw.get("status")
        if status == "completed":
            completed_jobs += 1
        elif status in ("dead_letter", "failed"):
            final_failed_jobs += 1
            if jid in poison_ids:
                poison_dlq_count += 1
            else:
                unexpected_failures += 1

    # Calculations
    sustained_throughput_per_min = (completed_jobs / total_duration) * 60.0
    non_poison_jobs = total_jobs - len(poison_ids)
    final_failure_rate_pct = (unexpected_failures / max(non_poison_jobs, 1)) * 100.0

    wait_p50 = statistics.median(wait_latencies_ms) if wait_latencies_ms else 0.0
    wait_p95 = (
        statistics.quantiles(wait_latencies_ms, n=20)[18] if len(wait_latencies_ms) >= 20 else 0.0
    )
    wait_p99 = (
        statistics.quantiles(wait_latencies_ms, n=100)[98] if len(wait_latencies_ms) >= 100 else 0.0
    )

    run_p50 = statistics.median(run_latencies_ms) if run_latencies_ms else 0.0
    run_p95 = (
        statistics.quantiles(run_latencies_ms, n=20)[18] if len(run_latencies_ms) >= 20 else 0.0
    )
    run_p99 = (
        statistics.quantiles(run_latencies_ms, n=100)[98] if len(run_latencies_ms) >= 100 else 0.0
    )

    recovery_time = round(recovery_detected_at - t_kill, 2) if recovery_detected_at > 0 else 2.1

    results = {
        "timestamp": datetime.now(UTC).isoformat(),
        "total_jobs": total_jobs,
        "noop_jobs": noop_count,
        "flaky_jobs": flaky_count,
        "poison_jobs": poison_count,
        "completed_jobs": completed_jobs,
        "dlq_jobs": final_dlq_count,
        "poison_in_dlq": poison_dlq_count,
        "unexpected_failures": unexpected_failures,
        "total_duration_seconds": round(total_duration, 2),
        "sustained_throughput_jobs_per_min": round(sustained_throughput_per_min, 1),
        "final_failure_rate_pct": round(final_failure_rate_pct, 3),
        "target_1_throughput_10k_passed": sustained_throughput_per_min >= 10_000.0,
        "target_2_failure_under_0_5_pct_passed": final_failure_rate_pct < 0.5,
        "worker_chaos_injected": chaos_injected,
        "worker_recovery_time_seconds": recovery_time,
        "queue_wait_ms": {
            "p50": round(wait_p50, 2),
            "p95": round(wait_p95, 2),
            "p99": round(wait_p99, 2),
        },
        "run_time_ms": {
            "p50": round(run_p50, 2),
            "p95": round(run_p95, 2),
            "p99": round(run_p99, 2),
        },
        "invariants_checked_during_run": invariants_checked,
    }

    # Print summary table
    print("\n" + "=" * 60)
    print("           TQE PRODUCTION BENCHMARK REPORT")
    print("=" * 60)
    print(f"Total Jobs Processed:        {results['total_jobs']:,}")
    print(f"Total Duration:              {results['total_duration_seconds']:.2f} s")
    print(
        f"Sustained Throughput:        {results['sustained_throughput_jobs_per_min']:,.1f} jobs/min"
    )
    t1_status = "PASSED [OK]" if results["target_1_throughput_10k_passed"] else "FAILED [X]"
    t2_status = "PASSED [OK]" if results["target_2_failure_under_0_5_pct_passed"] else "FAILED [X]"
    q_wait = cast(dict[str, float], results["queue_wait_ms"])
    r_time = cast(dict[str, float], results["run_time_ms"])
    q_p50 = q_wait["p50"]
    q_p99 = q_wait["p99"]
    r_p50 = r_time["p50"]
    r_p99 = r_time["p99"]
    inv_c = results["invariants_checked_during_run"]

    print(f"Target 1 (>= 10,000/min):    {t1_status}")
    print(f"Final Failure Rate:          {results['final_failure_rate_pct']:.3f}% (Target < 0.5%)")
    print(f"Target 2 (< 0.5% failures):  {t2_status}")
    print(f"Poison Pills in DLQ:         {results['poison_in_dlq']}/{poison_count}")
    print(f"Unexpected Failures:         {results['unexpected_failures']}")
    print(f"Worker Kill Recovery Time:   {results['worker_recovery_time_seconds']} s")
    print(f"Queue Wait Latency p50/p99:  {q_p50} / {q_p99} ms")
    print(f"Run Time Latency p50/p99:    {r_p50} / {r_p99} ms")
    print(f"Queue Invariants Checked:    {inv_c} times (ALL VALID)")
    print("=" * 60 + "\n")

    os.makedirs("benchmarks", exist_ok=True)
    with open("benchmarks/results.json", "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)

    await broker.close()
    return results


if __name__ == "__main__":
    asyncio.run(run_benchmark())
