# Configuration Reference

`llama-gate` loads configuration with the following precedence (highest to lowest):

1. **CLI flags** (e.g., `--deep-threshold 70000`)
2. **Environment variables** (e.g., `LLAMA_GATE_DEEP_THRESHOLD=70000`)
3. **Upstream `/slots` auto-discovery** (for `max_parallel_small` and `deep_threshold`, unless overridden by #1 or #2)
4. **Built-in defaults**

---

## Environment Variables & CLI Flags

| Environment Variable | CLI Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `LLAMA_GATE_UPSTREAM_URL` | `--upstream-url` | `str` | `http://127.0.0.1:1235` | Base URL (`http://` or `https://`) of upstream `llama-server`. Trailing `/` is stripped. |
| `LLAMA_GATE_HOST` | `--host` | `str` | `127.0.0.1` | Local IP/interface to bind uvicorn. |
| `LLAMA_GATE_PORT` | `--port` | `int` | `1233` | TCP listen port (`1–65535`). |
| `LLAMA_GATE_DEEP_THRESHOLD` | `--deep-threshold` | `int` | `50000` (or auto) | Prompt token cutoff (`>=`) requiring solitary exclusive execution. Setting this disables auto-computation from `n_ctx`. |
| `LLAMA_GATE_DEEP_THRESHOLD_RATIO` | `--deep-threshold-ratio` | `float` | `0.38` | Context ratio (`(0.0, 1.0]`) used to derive `deep_threshold = int(n_ctx * ratio)` during `/slots` discovery. |
| `LLAMA_GATE_MAX_SMALL` | `--max-small` | `int` | `2` (or auto) | Maximum concurrent small requests (`> 0`). Setting this disables auto-sizing from `/slots`. |
| `LLAMA_GATE_QUEUE_TIMEOUT` | `--queue-timeout` | `float` | `20.0` | Maximum seconds a request waits in queue before receiving `HTTP 429`. |
| `LLAMA_GATE_WATCHDOG_TTL` | `--watchdog-ttl` | `float` | `300.0` | Maximum lease age in seconds before watchdog reclamation frees the slot. |
| `LLAMA_GATE_RECONCILE_INTERVAL` | `--reconcile-interval` | `float` | `15.0` | Seconds between background `/slots` discovery & reconciliation probes (`0` disables background loop). |
| `LLAMA_GATE_CONNECT_TIMEOUT` | — | `float` | `5.0` | TCP connect timeout (seconds) to upstream `llama-server`. Streaming read timeout is unbounded (`None`). |
| `LLAMA_GATE_RETRY_AFTER_MIN` | — | `float` | `5.0` | Lower bound (seconds) for dynamic `Retry-After` headers on `429` responses. |
| `LLAMA_GATE_RETRY_AFTER_MAX` | — | `float` | `60.0` | Upper bound (seconds) for dynamic `Retry-After` headers (`>= retry_after_min`). |
| `LLAMA_GATE_CHARS_PER_TOKEN` | — | `float` | `3.3` | Character-to-token divisor used by the prompt token estimator (`> 0`). |
| `LLAMA_GATE_LOG_LEVEL` | `--log-level` | `str` | `INFO` | Python logging level (`CRITICAL`, `ERROR`, `WARNING`, `INFO`, `DEBUG`). |
| `LLAMA_GATE_MAX_CONNECTIONS` | — | `int` | `128` | `httpx.AsyncClient` maximum total connections to upstream. |
| `LLAMA_GATE_MAX_KEEPALIVE_CONNECTIONS` | — | `int` | `64` | `httpx.AsyncClient` maximum keepalive pooled connections. |
| — | `--access-log` | flag | `False` | Enable uvicorn per-request HTTP access logs. |
| — | `--version` | flag | — | Print installed version and exit. |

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

when medium-sized agentic prompts (e.g., 45K–65K tokens) still fit comfortably alongside one or two short interactive turns, while reserving solitary mode for genuinely deep contexts (`>= 70K`).

### Watchdog TTL vs. Long Prefill Turns

Set `LLAMA_GATE_WATCHDOG_TTL` comfortably above your longest expected single completion (prompt prefill + token decode). A `300`–`600` second TTL prevents premature lease reclamation during slow deep-context prefills while still guaranteeing recovery from unexpected task stalls.
