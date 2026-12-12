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
