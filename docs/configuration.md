# Configuration Reference

`llama-gate` loads configuration with the following precedence (highest to lowest):

1. **CLI flags** (e.g., `--queue-timeout 30`)
2. **Environment variables** (e.g., `LLAMA_GATE_QUEUE_TIMEOUT=30`)
3. **Built-in defaults**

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
| `LLAMA_GATE_FAST_LANE_MAX_CONCURRENCY` | — | `int` | `0` | Hard ceiling on simultaneously admitted fast-lane requests (`>= 0`). `0` (default) resolves to `max_concurrency`. Fast-lane requests bypass the token budget, so this ceiling prevents bursts from overwhelming the upstream server. |
| `LLAMA_GATE_DEEP_THRESHOLD` | `--deep-threshold` | `int` | `50000` | **Deprecated** (`/slots`-derived; unused under Basalt admission, kept loadable for one release). |
| `LLAMA_GATE_DEEP_THRESHOLD_RATIO` | `--deep-threshold-ratio` | `float` | `0.38` | **Deprecated** (`/slots`-derived; unused under Basalt admission). |
| `LLAMA_GATE_MAX_SMALL` | `--max-small` | `int` | `2` | **Deprecated** (`/slots`-derived; unused under Basalt admission). |
| `LLAMA_GATE_DEFAULT_N_CTX` | — | `int` | `131072` | **Deprecated** (`/slots`-derived; unused under Basalt admission). |
| `LLAMA_GATE_CHARS_PER_TOKEN` | `--chars-per-token` | `float` | `3.3` | Character-to-token divisor used by the prompt token estimator (`> 0`). |

### Queue, Watchdog & Dynamic `Retry-After`

| Environment Variable | CLI Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `LLAMA_GATE_QUEUE_TIMEOUT` | `--queue-timeout` | `float` | `20.0` | Maximum seconds a request waits in queue before receiving `HTTP 429`. |
| `LLAMA_GATE_QUEUE_POLL_INTERVAL` | — | `float` | `1.0` | **Deprecated** (`/slots`-derived; unused under Basalt admission). |
| `LLAMA_GATE_MAX_BACKGROUND` | `--max-background` | `int \| None` | `None` | Hard cap on simultaneously admitted background-lane requests. `None` (default) = unlimited; set to a positive integer to bound background occupancy. Honored under Basalt admission (restored in v0.3.0). |
| `LLAMA_GATE_BACKGROUND_RESERVE_SLOTS` | `--background-reserve-slots` | `int` | `0` | **Deprecated** (`/slots`-derived; unused under Basalt admission). |
| `LLAMA_GATE_BACKGROUND_QUEUE_TIMEOUT` | `--background-queue-timeout` | `float \| None` | `None` | Maximum seconds a background request waits in queue before receiving `HTTP 429`. `None` (default) = no timeout. Honored under Basalt admission (restored in v0.3.0). |
| `LLAMA_GATE_PEER_SLOTS_URL` | `--peer-slots-url` | `str \| None` | `None` | Base URL of a peer llama-server (e.g. `http://10.0.0.5:1235`). When set, the gate probes `GET {url}/slots` on a short interval and throttles admission while the peer is busy. `None` (default) = no probing. Honored under Basalt admission (restored in v0.3.0). |
| `LLAMA_GATE_PEER_PROBE_INTERVAL_S` | — | `float` | `2.0` | Seconds between peer `/slots` probes (`> 0`). Only active when `LLAMA_GATE_PEER_SLOTS_URL` is set. |
| `LLAMA_GATE_PEER_PROBE_TIMEOUT_S` | — | `float` | `2.0` | Per-probe HTTP timeout in seconds for the peer `/slots` probe (`> 0`). Probe failures are fail-open (peer-busy flag unchanged). |
| `LLAMA_GATE_WATCHDOG_TTL` | `--watchdog-ttl` | `float` | `300.0` | Maximum lease age in seconds before the watchdog reclaims it and frees the token budget. |
| `LLAMA_GATE_RECONCILE_INTERVAL` | `--reconcile-interval` | `float` | `15.0` | **Deprecated** (`/slots`-derived; unused under Basalt admission). |
| `LLAMA_GATE_RETRY_AFTER_MIN` | `--retry-after-min` | `float` | `5.0` | **Deprecated** (unused under Basalt admission; `Retry-After` is now computed from budget pressure + queue depth — see `docs/architecture.md` §4). |
| `LLAMA_GATE_RETRY_AFTER_MAX` | `--retry-after-max` | `float` | `60.0` | **Deprecated** (unused under Basalt admission). |
| `LLAMA_GATE_RETRY_AFTER_MIN_REMAINING` | — | `float` | `2.0` | **Deprecated** (unused under Basalt admission). |
| `LLAMA_GATE_EMA_SEED` | — | `float` | `10.0` | **Deprecated** (turn-duration EMA no longer drives `Retry-After`). |
| `LLAMA_GATE_EMA_ALPHA` | — | `float` | `0.15` | **Deprecated** (turn-duration EMA no longer drives `Retry-After`). |
| `LLAMA_GATE_EMA_MIN_DURATION` | — | `float` | `0.5` | **Deprecated** (turn-duration EMA no longer drives `Retry-After`). |

### Upstream Timeouts & HTTP Pool

| Environment Variable | CLI Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `LLAMA_GATE_CONNECT_TIMEOUT` | `--connect-timeout` | `float` | `5.0` | TCP connect timeout (seconds) to upstream `llama-server`. |
| `LLAMA_GATE_READ_TIMEOUT` | `--read-timeout` | `float \| None` | `None` (unbounded) | Upstream read timeout in seconds (`0`, `none`, or empty disables timeout for long prefill/SSE streams). |
| `LLAMA_GATE_PROBE_TIMEOUT` | `--probe-timeout` | `float` | `2.0` | Timeout (seconds) for upstream `/health` probes. |
| `LLAMA_GATE_DISCOVERY_TIMEOUT` | `--discovery-timeout` | `float` | `3.0` | **Deprecated** (`/slots`-derived; unused under Basalt admission). |
| `LLAMA_GATE_MAX_CONNECTIONS` | — | `int` | `128` | `httpx.AsyncClient` maximum total connections to upstream. |
| `LLAMA_GATE_MAX_KEEPALIVE_CONNECTIONS` | — | `int` | `64` | `httpx.AsyncClient` maximum keepalive pooled connections. |

### Logging

| Environment Variable | CLI Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `LLAMA_GATE_LOG_LEVEL` | `--log-level` | `str` | `INFO` | Application logging level (`CRITICAL`, `ERROR`, `WARNING`, `INFO`, `DEBUG`). |
| `LLAMA_GATE_HTTP_LOG_LEVEL` | `--http-log-level` | `str` | `WARNING` | Log level for `httpx`/`httpcore` upstream HTTP client logs (keeps 1 Hz health probes quiet). |
| `LLAMA_GATE_LOG_HEALTH_CHECKS` | `--log-health-checks` | `bool` | `false` | When `true` alongside `--access-log`, keeps HTTP `200` `GET /health` entries in `uvicorn.access`. |
| `LLAMA_GATE_OVERRIDE_LOG_INTERVAL` | `--override-log-interval` | `float` | `86400.0` | **Deprecated** (override auditing removed with `/slots` discovery; unused under Basalt admission). |
| — | `--access-log` | flag | `False` | Enable uvicorn per-request HTTP access logs. |
| — | `--version` | flag | — | Print installed version and exit. |

---

## Quiet Health-Check Logging

Load balancers like HAProxy often poll `GET /health` every 1 second. `llama-gate` prevents log bloat by default:

1. **`httpx` and `httpcore` default to `WARNING`** (`LLAMA_GATE_HTTP_LOG_LEVEL=WARNING`), eliminating per-probe `GET http://127.0.0.1:1235/health "HTTP/1.1 200 OK"` lines.
2. **State-transition `/health` logging:** `llama-gate` logs `WARNING` once when upstream `/health` transitions into an unhealthy state and `INFO` once when it recovers, while steady-state checks emit only at `DEBUG`.
3. **Access-log filter:** Even if `--access-log` is enabled, `HealthCheckAccessFilter` suppresses HTTP `200` `GET /health` access records unless `--log-health-checks` / `LLAMA_GATE_LOG_HEALTH_CHECKS=true` is set (non-200 `/health` failures are always logged).

---

## Tuning Guidance

### Token Budget & AIMD Concurrency

Basalt admission is entirely proxy-side (no upstream `/slots` discovery). Tune the two admission dials against your Basalt KV cache and latency targets:

- `LLAMA_GATE_TOKEN_BUDGET` (default `160000`): the in-flight token ceiling. Requests are admitted only while `in_flight_tokens + estimated_tokens <= token_budget`; oversized solo requests still run via the idle bypass. Raise it only if Basalt's KV cache has headroom for more concurrent context.
- `LLAMA_GATE_MIN_CONCURRENCY` / `LLAMA_GATE_MAX_CONCURRENCY` (default `1` / `4`): the AIMD bounds. The gate starts at `min_concurrency` and grows toward `max_concurrency` while measured inter-token latency stays under `LLAMA_GATE_ITL_CEILING_S` (default `0.035`); it shrinks back down on violations.
- `LLAMA_GATE_FAST_LANE_ENABLED` (default `True`): master kill switch for the fast lane. Set `False` to force every request — including short non-thinking ones — through the budget/concurrency machinery (Phase 4 rollback path).

### Watchdog TTL vs. Long Prefill Turns

Set `LLAMA_GATE_WATCHDOG_TTL` comfortably above your longest expected single completion (prompt prefill + token decode). A `300`–`600` second TTL prevents premature lease reclamation during slow deep-context prefills while still guaranteeing recovery from unexpected task stalls.
