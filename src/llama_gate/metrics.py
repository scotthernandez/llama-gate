"""Prometheus metrics formatting for llama-gate."""

from __future__ import annotations

from .gate import BasaltAdmissionGate

PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


def render_gate_metrics(gate: BasaltAdmissionGate, upstream_metrics: str = "") -> str:
    """Render llama-gate Prometheus metrics, optionally prefixed by upstream metrics."""
    lines = [
        "# HELP llama_gate_in_flight_tokens Total estimated tokens currently admitted.",
        "# TYPE llama_gate_in_flight_tokens gauge",
        f"llama_gate_in_flight_tokens {gate.in_flight_tokens}",
        "# HELP llama_gate_token_budget Configured token budget for concurrent admission.",
        "# TYPE llama_gate_token_budget gauge",
        f"llama_gate_token_budget {gate.config.token_budget}",
        "# HELP llama_gate_in_flight_leases Number of requests currently admitted (leases held).",
        "# TYPE llama_gate_in_flight_leases gauge",
        f"llama_gate_in_flight_leases {len(gate.in_flight_leases)}",
        # Compatibility alias for pre-v0.3.0 consumers (Grafana panel
        # 'Llama-Gate Slots & Queue Pressure', mcp_local_offload.py
        # _check_gate_capacity). Remove after cutover.
        "# HELP llama_gate_active_slots Deprecated alias for llama_gate_in_flight_leases.",
        "# TYPE llama_gate_active_slots gauge",
        f"llama_gate_active_slots {len(gate.in_flight_leases)}",
        # Fix #3: restore mode-labeled active_slots series (fast-lane -> small,
        # budget/deep -> deep) for pre-v0.3.0 dashboards/alerts.
        "# HELP llama_gate_active_slots_by_mode Active slots split by lane (small=fast-lane, deep=budget).",
        "# TYPE llama_gate_active_slots_by_mode gauge",
        f'llama_gate_active_slots_by_mode{{mode="small"}} {gate.snapshot()["active_small"]}',
        f'llama_gate_active_slots_by_mode{{mode="deep"}} {gate.snapshot()["active_deep"]}',
        "# HELP llama_gate_active_background_slots Background-lane requests currently in flight.",
        "# TYPE llama_gate_active_background_slots gauge",
        f"llama_gate_active_background_slots {gate._background_in_flight}",
        "# HELP llama_gate_peer_busy 1 when the peer /slots probe reports GPU contention (0 otherwise, or when probing disabled).",
        "# TYPE llama_gate_peer_busy gauge",
        f"llama_gate_peer_busy {1 if gate._peer_busy else 0}",
        "# HELP llama_gate_current_concurrency Current AIMD concurrency limit.",
        "# TYPE llama_gate_current_concurrency gauge",
        f"llama_gate_current_concurrency {gate.current_concurrency}",
        "# HELP llama_gate_min_concurrency Lower bound of the AIMD concurrency range.",
        "# TYPE llama_gate_min_concurrency gauge",
        f"llama_gate_min_concurrency {gate.config.min_concurrency}",
        "# HELP llama_gate_max_concurrency Upper bound of the AIMD concurrency range.",
        "# TYPE llama_gate_max_concurrency gauge",
        f"llama_gate_max_concurrency {gate.config.max_concurrency}",
        "# HELP llama_gate_itl_ceiling_seconds Inter-token latency ceiling for AIMD growth.",
        "# TYPE llama_gate_itl_ceiling_seconds gauge",
        f"llama_gate_itl_ceiling_seconds {gate.config.itl_ceiling_s}",
        "# HELP llama_gate_last_itl_sample_seconds Most recent measured inter-token latency sample.",
        "# TYPE llama_gate_last_itl_sample_seconds gauge",
        f"llama_gate_last_itl_sample_seconds {gate.last_itl_sample if gate.last_itl_sample is not None else 0}",
        "# HELP llama_gate_waiting_requests Number of requests currently queued in gate.",
        "# TYPE llama_gate_waiting_requests gauge",
        f"llama_gate_waiting_requests {len(gate.waiting_queue)}",
        "# HELP llama_gate_requests_total Total number of admission requests received.",
        "# TYPE llama_gate_requests_total counter",
        f"llama_gate_requests_total {gate.metrics_requests_total}",
        "# HELP llama_gate_fast_lane_total Total admissions granted via the fast lane.",
        "# TYPE llama_gate_fast_lane_total counter",
        f"llama_gate_fast_lane_total {gate.metrics_fast_lane_total}",
        "# HELP llama_gate_reclaimed_leases_total Total leases forcibly reclaimed by watchdog.",
        "# TYPE llama_gate_reclaimed_leases_total counter",
        f"llama_gate_reclaimed_leases_total {gate.metrics_reclaimed_total}",
        "# HELP llama_gate_queue_timeouts_total Total requests that timed out waiting in admission queue.",
        "# TYPE llama_gate_queue_timeouts_total counter",
        f"llama_gate_queue_timeouts_total {gate.metrics_timeouts_total}",
    ]
    gate_body = "\n".join(lines) + "\n"
    cleaned_upstream = upstream_metrics.strip()
    if cleaned_upstream:
        return f"{cleaned_upstream}\n\n{gate_body}"
    return gate_body
