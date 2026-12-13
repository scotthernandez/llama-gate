# Prometheus Metrics & Alerting

`llama-gate` exposes Prometheus metrics at `GET /metrics` (`text/plain; version=0.0.4; charset=utf-8`).

When upstream `llama-server` exposes `/metrics` (enabled via `--metrics` on `llama-server`), `llama-gate` fetches and prepends upstream `llamacpp_*` metrics before its own `llama_gate_*` metrics. If upstream `/metrics` is disabled or unreachable, `llama-gate` still returns its own gate metrics cleanly.

---

## Exported Metrics

| Metric | Type | Labels | Description |
| :--- | :--- | :--- | :--- |
| `llama_gate_in_flight_tokens` | `gauge` | — | Total estimated tokens currently admitted. |
| `llama_gate_token_budget` | `gauge` | — | Configured token budget for concurrent admission. |
| `llama_gate_in_flight_leases` | `gauge` | — | Number of requests currently admitted (leases held). |
| `llama_gate_active_slots` | `gauge` | — | Deprecated compatibility alias of `llama_gate_in_flight_leases` (retained for Grafana/mcp consumers during cutover). |
| `llama_gate_active_slots_by_mode` | `gauge` | `mode` | Compatibility series splitting active slots by lane: `mode="small"` (fast-lane) and `mode="deep"` (budget-admitted). Restored in v0.3.0 for dashboards that grouped on the old `active_slots{mode}` labels. |
| `llama_gate_active_background_slots` | `gauge` | — | Background-lane requests currently in flight. Restored in v0.3.0. |
| `llama_gate_peer_busy` | `gauge` | — | `1` when the optional peer `/slots` probe (`LLAMA_GATE_PEER_SLOTS_URL`) reports GPU contention; `0` otherwise, including when probing is disabled. Restored in v0.3.0. |
| `llama_gate_current_concurrency` | `gauge` | — | Current AIMD concurrency limit. |
| `llama_gate_min_concurrency` | `gauge` | — | Lower bound of the AIMD concurrency range. |
| `llama_gate_max_concurrency` | `gauge` | — | Upper bound of the AIMD concurrency range. |
| `llama_gate_itl_ceiling_seconds` | `gauge` | — | Inter-token latency ceiling for AIMD growth. |
| `llama_gate_last_itl_sample_seconds` | `gauge` | — | Most recent measured inter-token latency sample. |
| `llama_gate_waiting_requests` | `gauge` | — | Number of requests currently queued in gate. |
| `llama_gate_requests_total` | `counter` | — | Total number of admission requests received. |
| `llama_gate_fast_lane_total` | `counter` | — | Total admissions granted via the fast lane (small non-thinking requests that bypassed budget/concurrency checks). |
| `llama_gate_reclaimed_leases_total` | `counter` | — | Total leases forcibly reclaimed by watchdog. |
| `llama_gate_queue_timeouts_total` | `counter` | — | Total requests that timed out waiting in admission queue. |

---

## Removed in v0.3.0 (Basalt admission)

The following v0.2.x metrics were removed with the `/slots`-discovery rewrite. They are **not** resurrected because the underlying semantics no longer exist under Basalt proxy-side admission. Migration notes:

| Removed metric | Reason | Migration |
| :--- | :--- | :--- |
| `llama_gate_reconciliations_total` | `/slots` reconciliation loop removed; admission state is proxy-side and needs no reconciliation. | No replacement — drop the series from dashboards/alerts. |
| `llama_gate_deep_threshold_tokens` | Deep/small lane split replaced by a single token-budget admission model. | Use `llama_gate_token_budget` (configured budget) instead. |
| `llama_gate_max_parallel_small` | Small/deep concurrency split replaced by AIMD `min/max_concurrency`. | Use `llama_gate_max_concurrency`. |
| `llama_gate_turn_duration_ema_seconds` | Turn-duration EMA no longer drives `Retry-After`; backoff is computed from budget pressure + queue depth. | No replacement — drop the series. |

Also removed: the `mode` label on `llama_gate_active_slots` and `llama_gate_requests_total`. The bare `llama_gate_active_slots` alias still works; for mode-split views use `llama_gate_active_slots_by_mode{mode="small"|"deep"}` (restored in v0.3.0).

---

## Example Prometheus Scrape Configuration

```yaml
scrape_configs:
  - job_name: llama-gate
    scrape_interval: 15s
    metrics_path: /metrics
    static_configs:
      - targets: ["127.0.0.1:1233"]
```

---

## Example Alert Rules

```yaml
groups:
  - name: llama-gate
    rules:
      - alert: LlamaGateSustainedSaturation
        expr: rate(llama_gate_queue_timeouts_total[5m]) > 0.1
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "llama-gate is rejecting requests with HTTP 429"
          description: "Queue timeouts averaged {{ $value | humanize }} req/s over 5m."

      - alert: LlamaGateWatchdogReclamations
        expr: increase(llama_gate_reclaimed_leases_total[15m]) > 0
        labels:
          severity: warning
        annotations:
          summary: "llama-gate watchdog reclaimed stale slot lease(s)"
          description: "{{ $value }} lease(s) exceeded watchdog TTL in the last 15m."
```
