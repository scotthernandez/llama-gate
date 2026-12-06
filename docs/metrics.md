# Prometheus Metrics & Alerting

`llama-gate` exposes Prometheus metrics at `GET /metrics` (`text/plain; version=0.0.4; charset=utf-8`).

When upstream `llama-server` exposes `/metrics` (enabled via `--metrics` on `llama-server`), `llama-gate` fetches and prepends upstream `llamacpp_*` metrics before its own `llama_gate_*` metrics. If upstream `/metrics` is disabled or unreachable, `llama-gate` still returns its own gate metrics cleanly.

---

## Exported Metrics

| Metric | Type | Labels | Description |
| :--- | :--- | :--- | :--- |
| `llama_gate_active_slots` | `gauge` | `mode="small"` \| `"deep"` | Active admitted requests per execution mode. |
| `llama_gate_active_background_slots` | `gauge` | — | Active admitted requests carrying `background` priority. |
| `llama_gate_peer_busy` | `gauge` | — | Whether optional `peer_slots_url` reports active processing (`1=busy`, `0=idle`). |
| `llama_gate_waiting_requests` | `gauge` | — | Number of requests currently waiting in the admission queue. |
| `llama_gate_requests_total` | `counter` | `mode="small"` \| `"deep"` | Total admitted/attempted requests classified by mode. |
| `llama_gate_reclaimed_leases_total` | `counter` | — | Leases forcibly reclaimed by the watchdog after exceeding `watchdog_ttl`. |
| `llama_gate_queue_timeouts_total` | `counter` | — | Requests rejected with `HTTP 429` after exceeding `queue_timeout`. |
| `llama_gate_reconciliations_total` | `counter` | — | Counter resets triggered when physical `/slots` are idle and `in_flight` is empty. |
| `llama_gate_deep_threshold_tokens` | `gauge` | — | Current token cutoff separating small and deep turns. |
| `llama_gate_max_parallel_small` | `gauge` | — | Current concurrency limit for small turns. |
| `llama_gate_turn_duration_ema_seconds` | `gauge` | — | Exponential moving average of completed turn durations (seconds). |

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
