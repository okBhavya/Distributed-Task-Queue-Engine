"""TQE Real-Time Monitoring Dashboard.

Streamlit application designed for high-density observability across 50+ workers,
with sub-second refresh via st.fragment(run_every=0.5).
"""

import os
import time
from typing import Any

import pandas as pd
import requests
import streamlit as st

# Page Configuration (Dark theme & wide layout)
st.set_page_config(
    page_title="TQE - Distributed Task Queue",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Custom CSS for polished dark-mode styling
st.markdown(
    """
    <style>
    .metric-card {
        background-color: #1e293b;
        border-radius: 8px;
        padding: 16px;
        border: 1px solid #334155;
        margin-bottom: 12px;
    }
    .metric-title {
        color: #94a3b8;
        font-size: 0.85rem;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.05em;
    }
    .metric-value {
        color: #f8fafc;
        font-size: 1.8rem;
        font-weight: 700;
    }
    .metric-delta {
        font-size: 0.8rem;
        margin-top: 4px;
    }
    .status-badge-active {
        color: #4ade80;
        background: #064e3b;
        padding: 2px 8px;
        border-radius: 4px;
        font-weight: 600;
    }
    .status-badge-stale {
        color: #facc15;
        background: #713f12;
        padding: 2px 8px;
        border-radius: 4px;
        font-weight: 600;
    }
    .status-badge-dead {
        color: #f87171;
        background: #7f1d1d;
        padding: 2px 8px;
        border-radius: 4px;
        font-weight: 600;
    }
    </style>
    """,
    unsafe_allow_html=True,
)

API_DEFAULT = os.getenv("TQE_API_URL", os.getenv("API_URL", "http://localhost:8000"))

# --- SIDEBAR CONTROLS (Live outside fragment to avoid re-triggering inputs) ---
st.sidebar.title("⚡ TQE Control Center")
api_base = st.sidebar.text_input("API Base URL", value=API_DEFAULT)

st.sidebar.divider()
st.sidebar.subheader("🚀 Demo Load Generator")
st.sidebar.caption(
    "Inject synthetic workload to observe real-time throughput, scheduling, and error recovery."
)

task_type = st.sidebar.selectbox(
    "Task Type",
    ["noop", "sleep_ms", "flaky", "always_fail", "cpu_hash", "send_email_sim"],
    index=0,
)

job_count = st.sidebar.slider("Number of Jobs", min_value=10, max_value=2000, value=200, step=10)
queue_name = st.sidebar.text_input("Target Queue", value="default")
priority_val = st.sidebar.slider(
    "Priority (0 = Highest, 9 = Lowest)", min_value=0, max_value=9, value=5
)

flaky_p = 0.2
if task_type == "flaky":
    flaky_p = st.sidebar.slider(
        "Failure Probability (p)", min_value=0.05, max_value=0.95, value=0.25
    )

if st.sidebar.button("💥 Launch Workload", type="primary"):
    payload: dict[str, Any] = {}
    if task_type == "sleep_ms":
        payload = {"duration_ms": 20}
    elif task_type == "flaky":
        payload = {"p": flaky_p}
    elif task_type == "cpu_hash":
        payload = {"iterations": 5000}

    jobs_batch = [
        {
            "task": task_type,
            "payload": payload,
            "queue": queue_name,
            "priority": priority_val,
            "max_attempts": 3,
            "timeout_seconds": 30.0,
        }
        for _ in range(job_count)
    ]

    try:
        resp = requests.post(
            f"{api_base.rstrip('/')}/api/v1/jobs/batch",
            json={"jobs": jobs_batch},
            timeout=10.0,
        )
        if resp.status_code == 201:
            st.sidebar.success(f"Enqueued {job_count} '{task_type}' jobs!")
        elif resp.status_code == 429:
            st.sidebar.error("Backpressure Active: Queue Depth Exceeded (HTTP 429)")
        else:
            st.sidebar.error(f"Submission failed: {resp.status_code} - {resp.text}")
    except Exception as exc:
        st.sidebar.error(f"Cannot reach API: {exc}")

st.sidebar.divider()
st.sidebar.caption(f"Connected to: `{api_base}`")


# --- DATA RETRIEVAL HELPERS ---
def fetch_api(endpoint: str, base_url: str) -> dict[str, Any] | list[Any] | None:
    try:
        r = requests.get(f"{base_url.rstrip('/')}{endpoint}", timeout=2.0)
        if r.status_code == 200:
            return r.json()
        return None
    except Exception:
        return None


# --- LIVE DASHBOARD FRAGMENT (Runs every 0.5s) ---
@st.fragment(run_every=0.5)
def render_live_dashboard(api_url: str) -> None:
    t0 = time.time()
    snapshot = fetch_api("/api/v1/stats/snapshot", api_url)

    if snapshot is None or not isinstance(snapshot, dict):
        st.warning(
            f"⚠️ Cannot connect to TQE API server at `{api_url}`. "
            "Ensure the API service is running (`tqe api` or Docker container)."
        )
        return

    fetch_time_ms = int((time.time() - t0) * 1000)
    gen_at = snapshot.get("generated_at", int(time.time() * 1000))
    data_age_ms = max(0, int(time.time() * 1000) - gen_at)

    # Header with title and latency pill
    col_title, col_status = st.columns([3, 1])
    with col_title:
        st.title("⚡ Distributed Task Queue Engine")
    with col_status:
        status_html = (
            "<div style='text-align: right; padding-top: 15px; color: #94a3b8; font-size: 0.8rem;'>"
            f"🟢 <b>API Online</b> | Age: <b>{data_age_ms}ms</b> | "
            f"Fetch: <b>{fetch_time_ms}ms</b></div>"
        )
        st.markdown(status_html, unsafe_allow_html=True)

    # 4 Core Navigation Tabs
    tab_overview, tab_workers, tab_dlq, tab_explorer = st.tabs(
        ["📊 System Overview", "👷 Worker Fleet", "💀 Dead Letter Queue", "🔍 Job Explorer"]
    )

    metrics = snapshot.get("metrics", {})
    total_queued = snapshot.get("total_queued", 0)
    total_processing = snapshot.get("total_processing", 0)
    total_delayed = snapshot.get("total_delayed", 0)
    total_dlq = snapshot.get("total_dlq", 0)
    active_workers = snapshot.get("active_workers", 0)

    # --- TAB 1: OVERVIEW ---
    with tab_overview:
        # Top-level Metric Cards
        c1, c2, c3, c4, c5, c6 = st.columns(6)
        with c1:
            thru = metrics.get("throughput_per_min", 0.0)
            st.metric("Throughput", f"{thru:,.0f} /min")
        with c2:
            fail_rate = metrics.get("failure_rate_pct", 0.0)
            st.metric("Final Failure Rate", f"{fail_rate:.2f}%")
        with c3:
            st.metric("Ready (Queued)", f"{total_queued:,}")
        with c4:
            st.metric("In-Flight", f"{total_processing:,}")
        with c5:
            st.metric("Scheduled/Delayed", f"{total_delayed:,}")
        with c6:
            st.metric("Active Workers", f"{active_workers:,}")

        # Latency & DLQ Row
        c_lat1, c_lat2, c_lat3, c_dlq = st.columns([1, 1, 1, 1])
        lat = metrics.get("latency", {})
        wait_ms = lat.get("queue_wait_ms", {})
        run_ms = lat.get("run_time_ms", {})

        with c_lat1:
            st.metric(
                "Queue Wait p50 / p95 / p99",
                f"{wait_ms.get('p50', 0)} / {wait_ms.get('p95', 0)} / {wait_ms.get('p99', 0)} ms",
            )
        with c_lat2:
            st.metric(
                "Execution Time p50 / p95 / p99",
                f"{run_ms.get('p50', 0)} / {run_ms.get('p95', 0)} / {run_ms.get('p99', 0)} ms",
            )
        with c_lat3:
            completed_total = metrics.get("completed", 0)
            st.metric("Completed (60s)", f"{completed_total:,}")
        with c_dlq:
            st.metric("DLQ Backlog", f"{total_dlq:,}")

        st.divider()

        # Charts Section
        chart_col1, chart_col2 = st.columns([2, 1])

        with chart_col1:
            st.subheader("📈 Real-Time Throughput & Outcomes (Past 60 Seconds)")
            ts_list = metrics.get("timeseries", [])
            if ts_list:
                df_ts = pd.DataFrame(ts_list)
                df_ts["time"] = pd.to_datetime(df_ts["timestamp"], unit="s")
                df_ts = df_ts.set_index("time")[["completed", "failed", "enqueued"]]
                st.line_chart(df_ts, height=240, color=["#22c55e", "#ef4444", "#3b82f6"])
            else:
                st.info("Awaiting telemetry stream data...")

        with chart_col2:
            st.subheader("📦 Queue Depths by State")
            queues_dict = snapshot.get("queues", {})
            if queues_dict:
                df_q = pd.DataFrame.from_dict(queues_dict, orient="index")
                st.bar_chart(
                    df_q[["ready", "processing", "delayed", "dlq"]],
                    height=240,
                    color=["#3b82f6", "#f59e0b", "#8b5cf6", "#ef4444"],
                )
            else:
                st.info("No active queues registered.")

    # --- TAB 2: WORKER FLEET ---
    with tab_workers:
        st.subheader(f"👷 Connected Worker Fleet ({active_workers} Active)")
        raw_workers = snapshot.get("workers", [])
        if raw_workers:
            w_rows = []
            for w in raw_workers:
                uptime_str = f"{w.get('uptime_seconds', 0.0):.1f}s"
                time_since_hb = time.time() - float(w.get("last_heartbeat", time.time()))
                status_icon = (
                    "🟢 Active"
                    if time_since_hb < 5.0
                    else ("🟡 Stale" if time_since_hb < 15.0 else "🔴 Dead")
                )
                w_rows.append(
                    {
                        "Worker ID": w.get("worker_id"),
                        "Status": status_icon,
                        "Concurrency": w.get("concurrency"),
                        "In-Flight Jobs": len(w.get("in_flight_job_ids", [])),
                        "Processed": w.get("processed_count", 0),
                        "Failed": w.get("failed_count", 0),
                        "Uptime": uptime_str,
                        "Host": w.get("hostname", "unknown"),
                        "PID": w.get("pid", 0),
                    }
                )
            df_workers = pd.DataFrame(w_rows)
            st.dataframe(df_workers, use_container_width=True, hide_index=True)

            # Per-worker processed distribution chart
            st.subheader("📊 Work Distribution Across Fleet")
            df_chart = df_workers.set_index("Worker ID")[["Processed", "Failed"]]
            st.bar_chart(df_chart, height=200, color=["#3b82f6", "#ef4444"])
        else:
            st.warning("No worker processes currently connected.")

    # --- TAB 3: DEAD LETTERS ---
    with tab_dlq:
        st.subheader("💀 Dead-Letter Queue (DLQ) Management")
        q_selected = st.selectbox(
            "Select Queue", list(snapshot.get("queues", {"default": {}}).keys())
        )

        c_act1, c_act2, _ = st.columns([1, 1, 3])
        with c_act1:
            if st.button("🔄 Requeue All in DLQ", type="secondary"):
                try:
                    re_resp = requests.post(
                        f"{api_url.rstrip('/')}/api/v1/dlq/requeue",
                        json={"queue": q_selected, "limit": 500},
                        timeout=5.0,
                    )
                    if re_resp.status_code == 200:
                        st.success(
                            f"Requeued {re_resp.json().get('requeued_count', 0)} dead letters!"
                        )
                except Exception as exc:
                    st.error(f"Requeue failed: {exc}")

        with c_act2:
            if st.button("🗑️ Purge DLQ", type="secondary"):
                try:
                    p_resp = requests.delete(
                        f"{api_url.rstrip('/')}/api/v1/dlq",
                        params={"queue": q_selected},
                        timeout=5.0,
                    )
                    if p_resp.status_code == 200:
                        st.success(f"Purged {p_resp.json().get('purged_count', 0)} dead letters!")
                except Exception as exc:
                    st.error(f"Purge failed: {exc}")

        dlq_items = fetch_api(f"/api/v1/dlq?queue={q_selected}&limit=50", api_url)
        if dlq_items and isinstance(dlq_items, list):
            st.write(f"Showing **{len(dlq_items)}** dead-lettered jobs in `{q_selected}`:")
            for item in dlq_items:
                attempts_str = f"{item.get('attempts')}/{item.get('max_attempts')}"
                header = f"⚠️ Job: {item.get('id')} | Task: {item.get('task')}"
                with st.expander(f"{header} ({attempts_str} attempts)"):
                    st.write(f"**Last Error:** `{item.get('last_error')}`")
                    st.write(f"**Payload:** `{item.get('payload')}`")
                    if item.get("traceback"):
                        st.code(item.get("traceback"), language="python")
        else:
            st.info(f"Dead letter queue for '{q_selected}' is empty.")

    # --- TAB 4: JOB EXPLORER ---
    with tab_explorer:
        st.subheader("🔍 Job Explorer & Audit Event Timeline")
        search_id = st.text_input(
            "Look up Job by ID (UUID)", placeholder="e.g. 550e8400-e29b-41d4-a716-446655440000"
        )
        if search_id.strip():
            job_detail = fetch_api(f"/api/v1/jobs/{search_id.strip()}", api_url)
            if job_detail and isinstance(job_detail, dict):
                col_j1, col_j2 = st.columns([1, 1])
                with col_j1:
                    st.markdown(f"### Job: `{job_detail.get('id')}`")
                    st.write(f"**Task:** `{job_detail.get('task')}`")
                    st.write(f"**Status:** `{job_detail.get('status')}`")
                    st.write(f"**Queue:** `{job_detail.get('queue')}`")
                    st.write(f"**Priority:** `{job_detail.get('priority')}`")
                    att_str = f"{job_detail.get('attempts')} / {job_detail.get('max_attempts')}"
                    st.write(f"**Attempts:** `{att_str}`")
                    st.write(f"**Worker:** `{job_detail.get('worker_id') or 'N/A'}`")
                    st.json(
                        {"payload": job_detail.get("payload"), "result": job_detail.get("result")}
                    )
                with col_j2:
                    st.markdown("### 📜 Audit Event Timeline")
                    timeline = job_detail.get("timeline", [])
                    if timeline:
                        df_tl = pd.DataFrame(timeline)[
                            ["timestamp", "event_type", "worker_id", "version"]
                        ]
                        st.dataframe(df_tl, use_container_width=True, hide_index=True)
                    else:
                        st.info("No audit events recorded for this job.")
            else:
                st.error(f"Job `{search_id}` not found.")
        else:
            st.caption("Enter a job UUID above to inspect execution state and audit timeline.")


# Execute live dashboard
if __name__ == "__main__":
    render_live_dashboard(api_base)
