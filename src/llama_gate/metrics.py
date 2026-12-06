"""Prometheus metrics formatting for llama-gate."""

from __future__ import annotations

from .gate import DynamicAdmissionGate

PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


def render_gate_metrics(gate: DynamicAdmissionGate, upstream_metrics: str = "") -> str:
    """Render llama-gate Prometheus metrics, optionally prefixed by upstream metrics."""
    lines = [
        "# HELP llama_gate_active_slots Number of active slots currently admitted.",
        "# TYPE llama_gate_active_slots gauge",
        f'llama_gate_active_slots{{mode="small"}} {gate.active_small}',
        f'llama_gate_active_slots{{mode="deep"}} {gate.active_deep}',
        "# HELP llama_gate_active_background_slots Number of active background-priority slots currently admitted.",
        "# TYPE llama_gate_active_background_slots gauge",
        f"llama_gate_active_background_slots {gate.active_background}",
        "# HELP llama_gate_peer_busy Whether optional peer GPU /slots monitor reports active processing (1=busy, 0=idle).",
        "# TYPE llama_gate_peer_busy gauge",
        f"llama_gate_peer_busy {1 if gate.peer_busy else 0}",
        "# HELP llama_gate_waiting_requests Number of requests currently queued in gate.",
        "# TYPE llama_gate_waiting_requests gauge",
        f"llama_gate_waiting_requests {len(gate.waiting_queue)}",
        "# HELP llama_gate_requests_total Total number of admission requests received.",
        "# TYPE llama_gate_requests_total counter",
        f'llama_gate_requests_total{{mode="small"}} {gate.metrics_requests_total["small"]}',
        f'llama_gate_requests_total{{mode="deep"}} {gate.metrics_requests_total["deep"]}',
        "# HELP llama_gate_reclaimed_leases_total Total slot leases forcibly reclaimed by watchdog.",
        "# TYPE llama_gate_reclaimed_leases_total counter",
        f"llama_gate_reclaimed_leases_total {gate.metrics_reclaimed_total}",
        "# HELP llama_gate_queue_timeouts_total Total requests that timed out waiting in admission queue.",
        "# TYPE llama_gate_queue_timeouts_total counter",
        f"llama_gate_queue_timeouts_total {gate.metrics_timeouts_total}",
        "# HELP llama_gate_reconciliations_total Total state resets triggered by physical /slots reconciliation.",
        "# TYPE llama_gate_reconciliations_total counter",
        f"llama_gate_reconciliations_total {gate.metrics_reconciliations_total}",
        "# HELP llama_gate_deep_threshold_tokens Active token threshold for solitary deep admission.",
        "# TYPE llama_gate_deep_threshold_tokens gauge",
        f"llama_gate_deep_threshold_tokens {gate.deep_threshold}",
        "# HELP llama_gate_max_parallel_small Active concurrency ceiling for small requests.",
        "# TYPE llama_gate_max_parallel_small gauge",
        f"llama_gate_max_parallel_small {gate.max_parallel_small}",
        "# HELP llama_gate_turn_duration_ema_seconds Exponential moving average of completed turn duration in seconds.",
        "# TYPE llama_gate_turn_duration_ema_seconds gauge",
        f"llama_gate_turn_duration_ema_seconds {gate.turn_duration_ema:.3f}",
    ]
    gate_body = "\n".join(lines) + "\n"
    cleaned_upstream = upstream_metrics.strip()
    if cleaned_upstream:
        return f"{cleaned_upstream}\n\n{gate_body}"
    return gate_body
