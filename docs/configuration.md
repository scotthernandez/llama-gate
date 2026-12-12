# Configuration Reference

`llama-gate` loads configuration with the following precedence (highest to lowest):

1. **CLI flags** (e.g., `--deep-threshold 70000`)
2. **Environment variables** (e.g., `LLAMA_GATE_DEEP_THRESHOLD=70000`)
3. **Upstream `/slots` auto-discovery** (for `max_parallel_small` and `deep_threshold`, unless overridden by #1 or #2)
4. **Built-in defaults**

---

## Environment Variables & CLI Flags

### Core Proxy & Routing

| Environment Variable | CLI Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `LLAMA_GATE_UPSTREAM_URL` | `--upstream-url` | `str` | `http://127.0.0.1:1235` | Base URL (`http://` or `https://`) of upstream `llama-server`. Trailing `/` is stripped. |
| `LLAMA_GATE_HOST` | `--host` | `str` | `127.0.0.1` | Local IP/interface to bind uvicorn. |
| `LLAMA_GATE_PORT` | `--port` | `int` | `1233` | TCP listen port (`1–65535`). |
| `LLAMA_GATE_GATED_PATHS` | `--gated-paths` | `str` | `/v1/chat/completions,/v1/completions,/completion,/v1/messages,/v1/responses` | Comma-separated `POST` paths routed through the admission gate. Cannot include `/health`, `/metrics`, or `/slots`. |

### Admission & Token Budget

| Environment Variable | CLI Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `LLAMA_GATE_TOKEN_BUDGET` | — | `int` | `160000` | In-flight token budget (`> 0`); a request is admitted only when `in_flight_tokens + estimated_tokens <= token_budget`. Basalt proxy-side admission. |
| `LLAMA_GATE_MIN_CONCURRENCY` | — | `int` | `1` | AIMD concurrency floor (`>= 1`). |
| `LLAMA_GATE_MAX_CONCURRENCY` | — | `int` | `4` | AIMD concurrency ceiling (`>= 1`, `>= min_concurrency`). |
| `LLAMA_GATE_ITL_CEILING_S` | — | `float` | `0.035` | Inter-token latency ceiling (seconds, `> 0`) for AIMD growth. |
| `LLAMA_GATE_FAST_LANE_MAX_TOKENS` | — | `int` | `8000` | Requests whose prompt-token estimate plus requested completion budget is below this token count bypass budget checks (`>= 0`). |
| `LLAMA_GATE_FAST_LANE_ENABLED` | — | `bool` | `True` | Master toggle for the fast lane; `False` disables it entirely (Phase 4 kill switch). |
| `LLAMA_GATE_DEEP_THRESHOLD` | `--deep-threshold` | `int` | `50000` (or auto) | **Deprecated** (`/slots`-derived; unused under Basalt admission). Prompt token cutoff (`>=`) requiring solitary exclusive execution. Setting this disables auto-computation from `n_ctx`. |
| `LLAMA_GATE_DEEP_THRESHOLD_RATIO` | `--deep-threshold-ratio` | `float` | `0.38` | Context ratio (`(0.0, 1.0]`) used to derive `deep_threshold = int(n_ctx * ratio)` during `/slots` discovery. |
| `LLAMA_GATE_MAX_SMALL` | `--max-small` | `int` | `2` (or auto) | Maximum concurrent small requests (`> 0`). Setting this disables auto-sizing from `/slots`. |
| `LLAMA_GATE_DEFAULT_N_CTX` | — | `int` | `131072` | Fallback context size used if `/slots` omits `n_ctx`. |
| `LLAMA_GATE_CHARS_PER_TOKEN` | `--chars-per-token` | `float` | `3.3` | Character-to-token divisor used by the prompt token estimator (`> 0`). |

### Queue, Watchdog & Dynamic `Retry-After`

| Environment Variable | CLI Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `LLAMA_GATE_QUEUE_TIMEOUT` | `--queue-timeout` | `float` | `20.0` | Maximum seconds a request waits in queue before receiving `HTTP 429`. |
| `LLAMA_GATE_QUEUE_POLL_INTERVAL` | — | `float` | `1.0` | Maximum condition wait slice (seconds) while checking queue timeout. |
| `LLAMA_GATE_MAX_BACKGROUND` | `--max-background` | `int \| None` | `None` | Maximum concurrent `background`-priority requests (`0`, `none`, or empty leaves unbounded). |
| `LLAMA_GATE_BACKGROUND_RESERVE_SLOTS` | `--background-reserve-slots` | `int` | `0` | Number of interactive small slots reserved away from background-priority admission (`>= 0`). |
| `LLAMA_GATE_BACKGROUND_QUEUE_TIMEOUT` | `--background-queue-timeout` | `float \| None` | `None` | Queue timeout override (seconds) for `background`-priority requests (`0` enables fail-fast `429`). |
| `LLAMA_GATE_PEER_SLOTS_URL` | `--peer-slots-url` | `str \| None` | `None` | Optional peer `llama-server` `/slots` URL (`http://`/`https://`); pauses background traffic when any peer slot has `is_processing=true` (fail-open). |
| `LLAMA_GATE_WATCHDOG_TTL` | `--watchdog-ttl` | `float` | `300.0` | Maximum lease age in seconds before watchdog reclamation frees the slot. |
| `LLAMA_GATE_RECONCILE_INTERVAL` | `--reconcile-interval` | `float` | `15.0` | Seconds between background `/slots` discovery & reconciliation probes (`0` disables background loop). |
| `LLAMA_GATE_RETRY_AFTER_MIN` | `--retry-after-min` | `float` | `5.0` | Lower bound (seconds) for dynamic `Retry-After` headers on `429` responses. |
| `LLAMA_GATE_RETRY_AFTER_MAX` | `--retry-after-max` | `float` | `60.0` | Upper bound (seconds) for dynamic `Retry-After` headers (`>= retry_after_min`). |
| `LLAMA_GATE_RETRY_AFTER_MIN_REMAINING` | — | `float` | `2.0` | Floor (seconds) on remaining active turn time when computing `Retry-After`. |
| `LLAMA_GATE_EMA_SEED` | — | `float` | `10.0` | Initial turn-duration EMA seed in seconds. |
| `LLAMA_GATE_EMA_ALPHA` | — | `float` | `0.15` | Smoothing factor (`(0.0, 1.0]`) applied on each completed request release. |
| `LLAMA_GATE_EMA_MIN_DURATION` | — | `float` | `0.5` | Minimum recorded request duration (seconds) fed into the EMA. |

### Upstream Timeouts & HTTP Pool

| Environment Variable | CLI Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `LLAMA_GATE_CONNECT_TIMEOUT` | `--connect-timeout` | `float` | `5.0` | TCP connect timeout (seconds) to upstream `llama-server`. |
| `LLAMA_GATE_READ_TIMEOUT` | `--read-timeout` | `float \| None` | `None` (unbounded) | Upstream read timeout in seconds (`0`, `none`, or empty disables timeout for long prefill/SSE streams). |
| `LLAMA_GATE_PROBE_TIMEOUT` | `--probe-timeout` | `float` | `2.0` | Timeout (seconds) for `/health`, `/metrics`, `/slots`, and reconciliation probes. |
| `LLAMA_GATE_DISCOVERY_TIMEOUT` | `--discovery-timeout` | `float` | `3.0` | Timeout (seconds) for `/slots` topology discovery requests. |
| `LLAMA_GATE_MAX_CONNECTIONS` | — | `int` | `128` | `httpx.AsyncClient` maximum total connections to upstream. |
| `LLAMA_GATE_MAX_KEEPALIVE_CONNECTIONS` | — | `int` | `64` | `httpx.AsyncClient` maximum keepalive pooled connections. |

### Logging & Override Auditing

| Environment Variable | CLI Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `LLAMA_GATE_LOG_LEVEL` | `--log-level` | `str` | `INFO` | Application logging level (`CRITICAL`, `ERROR`, `WARNING`, `INFO`, `DEBUG`). |
| `LLAMA_GATE_HTTP_LOG_LEVEL` | `--http-log-level` | `str` | `WARNING` | Log level for `httpx`/`httpcore` upstream HTTP client logs (keeps 1 Hz health probes quiet). |
| `LLAMA_GATE_LOG_HEALTH_CHECKS` | `--log-health-checks` | `bool` | `false` | When `true` alongside `--access-log`, keeps HTTP `200` `GET /health` entries in `uvicorn.access`. |
| `LLAMA_GATE_OVERRIDE_LOG_INTERVAL` | `--override-log-interval` | `float` | `86400.0` | Seconds between periodic reminder logs when explicit overrides are active (`0` disables daily reminders). |
| — | `--access-log` | flag | `False` | Enable uvicorn per-request HTTP access logs. |
| — | `--version` | flag | — | Print installed version and exit. |

---

## Quiet Health-Check Logging

Load balancers like HAProxy often poll `GET /health` every 1 second. `llama-gate` prevents log bloat by default:

1. **`httpx` and `httpcore` default to `WARNING`** (`LLAMA_GATE_HTTP_LOG_LEVEL=WARNING`), eliminating per-probe `GET http://127.0.0.1:1235/health "HTTP/1.1 200 OK"` lines.
2. **State-transition `/health` logging:** `llama-gate` logs `WARNING` once when upstream `/health` transitions into an unhealthy state and `INFO` once when it recovers, while steady-state checks emit only at `DEBUG`.
3. **Access-log filter:** Even if `--access-log` is enabled, `HealthCheckAccessFilter` suppresses HTTP `200` `GET /health` access records unless `--log-health-checks` / `LLAMA_GATE_LOG_HEALTH_CHECKS=true` is set (non-200 `/health` failures are always logged).

---

## Startup & Daily Override Auditing

When `LLAMA_GATE_MAX_SMALL` or `LLAMA_GATE_DEEP_THRESHOLD` is pinned explicitly, `llama-gate` compares your configured value against the upstream `/slots` topology (`slots` and `int(n_ctx * ratio)`):

- **At startup (first discovery) and whenever upstream topology changes:** Logs the resolved topology (`override` vs `auto`) and emits a `WARNING` if an explicit override differs from the discovered value (or `INFO` if it matches).
- **Daily reminder:** While any explicit override remains active, repeats the audit comparison once every `LLAMA_GATE_OVERRIDE_LOG_INTERVAL` seconds (default `86400s` = 24 hours; set to `0` to disable periodic reminders) so stale overrides after an upstream `-np` or `-c` change remain visible in logs.
- **`/health` visibility:** `GET /health` always reports both `gate.discovered` and `gate.overrides` (including `configured`, `discovered`, and `differs`).

---

## Tuning Guidance

### Auto-Discovery vs. Explicit Overrides

By default, `llama-gate` probes `GET /slots` on startup:

- `max_parallel_small` adapts to `len(slots)` (matching `llama-server -np N`).
- `deep_threshold` adapts to `int(n_ctx * LLAMA_GATE_DEEP_THRESHOLD_RATIO)` (for example, `131072 * 0.38 = 49807`).

If you swap models or run `-np 4` with a unified 128K KV cache (`131072`), consider setting an explicit ceiling such as:

```bash
LLAMA_GATE_DEEP_THRESHOLD=70000
```

when medium-sized agentic prompts (e.g., 45K–65K tokens) still fit comfortably alongside one or two short interactive turns, while reserving solitary mode for genuinely deep contexts (`>= 70K`). Leave `LLAMA_GATE_MAX_SMALL` unset unless you intentionally want a stricter concurrency cap than `llama-server -np`.

### Watchdog TTL vs. Long Prefill Turns

Set `LLAMA_GATE_WATCHDOG_TTL` comfortably above your longest expected single completion (prompt prefill + token decode). A `300`–`600` second TTL prevents premature lease reclamation during slow deep-context prefills while still guaranteeing recovery from unexpected task stalls.
