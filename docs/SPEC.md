# `llama-gate` Specification (`v0.1.0`)

This specification defines the configuration contract, normative runtime behavior, and explicit undefined/unmanaged boundaries for `llama-gate`.

---

## 1. Scope & Execution Model

`llama-gate` is a **single-process, single-upstream** HTTP/1.1 reverse proxy and token-budget admission controller designed for `llama.cpp` (`llama-server` running `-np >= 2`).

- **Unit of isolation:** Prompt size classification (`small` vs. `deep`) per admitted HTTP `POST` request on configured gated endpoints.
- **State residency:** All queues, in-flight leases, EMA statistics, and discovery snapshots live strictly in process memory (`asyncio` single event loop).

---

## 2. Configuration Contract

### 2.1 Precedence Order (Highest to Lowest)

1. **CLI flags** (`--port`, `--deep-threshold`, `--max-small`, etc.)
2. **Environment variables** (`LLAMA_GATE_*`)
3. **Upstream `GET /slots` auto-discovery** (applies to `max_parallel_small` and `deep_threshold` unless explicitly pinned by #1 or #2)
4. **Built-in defaults**

Explicitly setting `LLAMA_GATE_MAX_SMALL` / `--max-small` sets `max_small_explicit = True`. Explicitly setting `LLAMA_GATE_DEEP_THRESHOLD` / `--deep-threshold` sets `deep_threshold_explicit = True`.

### 2.2 Parameters & Validation Bounds

Validation runs fail-fast at startup (`GateConfig.validate()`). Any out-of-range or unparseable value raises `ValueError` (or exits non-zero from the CLI) before binding a socket.

#### Routing & Server

| Parameter (`GateConfig`) | Env Var (`LLAMA_GATE_*`) | CLI Flag | Default | Validation Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `upstream_url` | `UPSTREAM_URL` | `--upstream-url` | `http://127.0.0.1:1235` | Valid `http://` or `https://` URL with non-empty host; trailing `/` stripped |
| `host` | `HOST` | `--host` | `127.0.0.1` | Non-empty after stripping whitespace |
| `port` | `PORT` | `--port` | `1233` | Integer in `1..65535` |
| `gated_paths` | `GATED_PATHS` | `--gated-paths` | `/v1/chat/completions`, `/v1/completions`, `/completion`, `/v1/messages`, `/v1/responses` | Non-empty tuple (deduplicated, order-preserved); each path starts with `/`, has no whitespace, and is not `/health`, `/metrics`, or `/slots` |
| `access_log` | — | `--access-log` | `False` | Boolean flag (CLI only; uvicorn per-request access log) |

#### Admission & Token Budget

| Parameter | Env Var (`LLAMA_GATE_*`) | CLI Flag | Default | Validation Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `deep_threshold` | `DEEP_THRESHOLD` | `--deep-threshold` | `50000` (or auto) | Integer `> 0` |
| `deep_threshold_ratio` | `DEEP_THRESHOLD_RATIO` | `--deep-threshold-ratio` | `0.38` | Float in `(0.0, 1.0]` |
| `max_parallel_small` | `MAX_SMALL` | `--max-small` | `2` (or auto) | Integer `> 0` |
| `default_n_ctx` | `DEFAULT_N_CTX` | — | `131072` | Integer `> 0` (fallback if `/slots[0].n_ctx` missing/invalid) |
| `chars_per_token` | `CHARS_PER_TOKEN` | `--chars-per-token` | `3.3` | Float `> 0` |

#### Queue, Watchdog & EMA Backpressure

| Parameter | Env Var (`LLAMA_GATE_*`) | CLI Flag | Default | Validation Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `queue_timeout` | `QUEUE_TIMEOUT` | `--queue-timeout` | `20.0` | Float `> 0` (seconds) |
| `queue_poll_interval` | `QUEUE_POLL_INTERVAL` | — | `1.0` | Float `> 0` (max condition wait slice in seconds) |
| `watchdog_ttl` | `WATCHDOG_TTL` | `--watchdog-ttl` | `300.0` | Float `> 0` (seconds) |
| `reconcile_interval` | `RECONCILE_INTERVAL` | `--reconcile-interval` | `15.0` | Float `>= 0` (`0` disables periodic loop) |
| `retry_after_min` | `RETRY_AFTER_MIN` | `--retry-after-min` | `5.0` | Float `> 0` |
| `retry_after_max` | `RETRY_AFTER_MAX` | `--retry-after-max` | `60.0` | Float `>= retry_after_min` |
| `retry_after_min_remaining` | `RETRY_AFTER_MIN_REMAINING` | — | `2.0` | Float `>= 0` |
| `ema_seed` | `EMA_SEED` | — | `10.0` | Float `> 0` (seconds) |
| `ema_alpha` | `EMA_ALPHA` | — | `0.15` | Float in `(0.0, 1.0]` |
| `ema_min_duration` | `EMA_MIN_DURATION` | — | `0.5` | Float `> 0` (seconds) |

#### Upstream HTTP Client & Timeouts

| Parameter | Env Var (`LLAMA_GATE_*`) | CLI Flag | Default | Validation Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `connect_timeout` | `CONNECT_TIMEOUT` | `--connect-timeout` | `5.0` | Float `> 0` (seconds) |
| `read_timeout` | `READ_TIMEOUT` | `--read-timeout` | `None` | `None` (unbounded) or float `> 0`; `"0"`, `"0.0"`, `"none"`, `"null"`, `""` parse as `None` |
| `probe_timeout` | `PROBE_TIMEOUT` | `--probe-timeout` | `2.0` | Float `> 0` (`/health`, `/metrics`, `/slots`, reconcile) |
| `discovery_timeout` | `DISCOVERY_TIMEOUT` | `--discovery-timeout` | `3.0` | Float `> 0` (`/slots` discovery) |
| `max_connections` | `MAX_CONNECTIONS` | — | `128` | Integer `> 0` |
| `max_keepalive_connections` | `MAX_KEEPALIVE_CONNECTIONS` | — | `64` | Integer `>= 0` |

#### Logging & Override Auditing

| Parameter | Env Var (`LLAMA_GATE_*`) | CLI Flag | Default | Validation Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `log_level` | `LOG_LEVEL` | `--log-level` | `INFO` | One of `CRITICAL`, `ERROR`, `WARNING`, `INFO`, `DEBUG` (case-insensitive) |
| `http_log_level` | `HTTP_LOG_LEVEL` | `--http-log-level` | `WARNING` | One of `CRITICAL`, `ERROR`, `WARNING`, `INFO`, `DEBUG` (applied to `httpx`, `httpcore`) |
| `log_health_checks` | `LOG_HEALTH_CHECKS` | `--log-health-checks` | `False` | Boolean (`1/true/yes/on` vs `0/false/no/off`); keeps `GET /health 200` in `uvicorn.access` |
| `override_log_interval` | `OVERRIDE_LOG_INTERVAL` | `--override-log-interval` | `86400.0` | Float `>= 0` (`0` disables periodic override reminders) |

---

## 3. Expected Behavior (Normative Guarantees)

### 3.1 Prompt Classification (`estimate_prompt_tokens`)
1. If JSON body field `x_tokens` is a non-negative `int` (excluding `bool`), it is returned verbatim.
2. Otherwise, characters are summed across:
   - `messages[*].content` (strings or multipart lists extracting `"text"`, `"input_text"`, or nested `"content"` up to depth 8) plus non-empty compact-JSON `messages[*].tool_calls`
   - Top-level `system` (string or text blocks)
   - Non-empty compact-JSON top-level `tools`
   - `prompt` (string or list of strings)
   - `input` (string or structured text blocks)
3. Estimated tokens = `int(total_chars / chars_per_token)`.
4. Malformed or non-object request bodies do **not** fail in the gate: they estimate `0` tokens (`small`), default `stream=False`, and forward the raw request bytes unchanged to upstream.
5. Classification: `is_deep = (tokens >= deep_threshold)`.

### 3.2 Admission Control & Anti-Starvation (`DynamicAdmissionGate`)
1. **FIFO queuing:** Every arriving gated request appends `(call_id, is_deep, enqueue_monotonic)` to `waiting_queue`.
2. **Small admission (`not is_deep`):** Admitted iff `active_deep == 0`, `active_small < max_parallel_small`, and no `is_deep` waiter exists ahead of it in `waiting_queue[:idx]`.
3. **Deep admission (`is_deep`):** Admitted iff `idx == 0`, `active_deep == 0`, and `active_small == 0` (solitary exclusive access).
4. **Queue timeout & backpressure:** Using `time.monotonic()`, if `elapsed >= queue_timeout` without admission, `metrics_timeouts_total` increments, the entry is removed from `waiting_queue`, remaining waiters are notified, and `llama-gate` returns **HTTP `429`** with:
   - Header `Retry-After: <int>` computed from `turn_duration_ema` and queue depth, clamped to `[retry_after_min, retry_after_max]` (or `retry_after_min` if `in_flight` is empty).
   - JSON body `{"error": {"message": ..., "type": "rate_limit_error", "code": 429, "retry_after": <int>}}`.
5. **Cancellation safety:** Task cancellation while queued removes the caller from `waiting_queue` in `finally:` and calls `cond.notify_all()` so subsequent requests cannot stall.
6. **Idempotent release & EMA update:** `release(call_id)` checks membership in `in_flight`; if present, pops the lease, updates `turn_duration_ema = (1 - ema_alpha) * ema + ema_alpha * max(ema_min_duration, clock() - lease_t)`, decrements the active counter (clamped `>= 0`), and wakes all waiters. Repeat calls are no-ops returning `False`.

### 3.3 HTTP Proxying & Streaming Lifecycle
1. **Path routing:** Only `POST` requests matching `gated_paths` enter admission control. All other methods/paths (`GET /v1/models`, `/props`, `/tokenize`, Web UI assets, etc.) pass through directly to `upstream_url` preserving path and query string.
2. **Header hygiene:** All RFC 7230 §6.1 hop-by-hop headers, `content-length`, `content-encoding`, `host`, and any header names nominated in `Connection` are stripped on both request and response forwarding. `GZipMiddleware` is never attached.
3. **Streaming (`stream: true`):**
   - `client.send(..., stream=True)` runs **before** returning `StreamingResponse`. Upstream connection errors return **HTTP `502`** JSON and release the slot immediately; upstream `4xx`/`5xx` responses propagate their exact status code and body.
   - Successful streams (`< 400`) ensure `Cache-Control: no-cache` and `X-Accel-Buffering: no`.
   - `request.is_disconnected()` is checked between yielded chunks; on client disconnect, the stream aborts and closes `upstream_resp`.
   - Both generator `finally:` and Starlette `BackgroundTask(gate.release, call_id)` guarantee slot release.
4. **Non-streaming (`stream: false`):** Upstream response status, body, and filtered headers are returned verbatim; `httpx.HTTPError` returns **HTTP `502`** JSON; `finally:` guarantees slot release.

### 3.4 Discovery, Override Auditing, Watchdog & Reconciliation
1. **Topology discovery (`discover_upstream`):** Runs once at startup (`lifespan`) and every `reconcile_interval` (if `> 0`). Updates `max_parallel_small` (unless `max_small_explicit`) and `deep_threshold` to `max(1, int(n_ctx * deep_threshold_ratio))` (unless `deep_threshold_explicit`), waking queued waiters if capacity or thresholds changed.
2. **Override auditing:**
   - Whenever topology signature `(slots, n_ctx, max_parallel_small, deep_threshold)` changes (including first discovery), logs the resolved topology (`auto` vs `override`) and compares each active override against discovered `/slots` values: **`WARNING`** if `configured != discovered`, **`INFO`** if equal.
   - If upstream `/slots` is unreachable on startup while overrides are active, logs an `INFO` notice listing pending explicit overrides.
   - While overrides remain active and topology is unchanged, repeats the comparison at **`override_log_interval`** (default `86400s` = once daily; `0` disables).
3. **Watchdog TTL:** On every `acquire()` and every `reconcile_active_slots()` tick, any in-flight lease older than `watchdog_ttl` is forcibly reclaimed (`metrics_reclaimed_total += 1`, `WARNING` logged, active counter decremented).
4. **Physical reconciliation:** When `GET /slots` reports zero `is_processing` slots **and** `in_flight` is empty while `active_small > 0` or `active_deep > 0`, counters reset to `0`, `metrics_reconciliations_total` increments, and waiters wake. Counters are never reset while `in_flight` is non-empty.

### 3.5 Health, Metrics & Logging Noise Control
- **`GET /health`:** Probes upstream `/health` (`probe_timeout`). Returns `200` with `{"status": "ok", "gate": snapshot, "upstream": "healthy"}` (`snapshot` includes `discovered` and `overrides`), or `503` on non-200 / error / uninitialized client. State transitions log `WARNING` (healthy→unhealthy) and `INFO` (unhealthy→healthy) once; steady-state probes emit at `DEBUG` only.
- **`GET /metrics`:** Fetches upstream `/metrics` (`probe_timeout`, fail-open if disabled/unreachable) and appends all `llama_gate_*` gauges and counters (`text/plain; version=0.0.4; charset=utf-8`).
- **`GET /slots`:** Proxies upstream `/slots` (`probe_timeout`), returning `502` on `httpx.HTTPError`.
- **Quiet access/client logs:** `httpx`/`httpcore` default to `WARNING`; `uvicorn.access` filters `GET /health` `200` unless `log_health_checks=True`.

---

## 4. Undefined & Unmanaged Behavior

The following scenarios lie outside `llama-gate`'s guarantees:

1. **Direct / out-of-band upstream traffic:** Clients bypassing `llama-gate` to call `llama-server` directly consume slots unseen by `DynamicAdmissionGate`. `llama-gate` will neither count nor pause for external slots except that physical reconciliation avoids resetting active counters when `/slots` is busy.
2. **Multi-worker / multi-instance deployments:** Running `uvicorn --workers > 1` or multiple `llama-gate` replicas in front of one `llama-server` splits admission state across independent processes and voids solitary/concurrency guarantees.
3. **Tokenizer vs. heuristic divergence:** Because `estimate_prompt_tokens` uses a character divisor (`chars / 3.3`), non-ASCII/CJK text, code with dense symbols, chat template framing, multimodal image/audio tokens, and requested completion length (`max_tokens`) can diverge from true KV consumption unless the caller supplies `x_tokens`.
4. **KV cache / VRAM overflow:** `llama-gate` schedules slots by request count and prompt tokens only; it does not read KV memory utilization, predict prefix-cache hit rates, or block a single prompt that exceeds `llama-server`'s `n_ctx`.
5. **Watchdog reclamation does not abort upstream work:** Reclaiming a lease past `watchdog_ttl` frees the permit inside `llama-gate` only; it does **not** close or cancel the underlying upstream HTTP request if `llama-server` is still running it, allowing temporary upstream oversubscription until that request ends.
6. **Silent prefill stalls vs. client disconnects:** `request.is_disconnected()` is polled between chunks yielded by `upstream_resp.aiter_bytes()`. If a client disconnects while upstream is silently prefilling before emitting its first SSE chunk (with `read_timeout=None`), upstream generation continues until a chunk arrives or ASGI terminates the task.
7. **Security, auth, and edge controls:** `llama-gate` provides no authentication, API-key validation, per-tenant quotas, TLS termination, or CORS handling. Deploy behind a reverse proxy (e.g., HAProxy/Nginx) when untrusted networks are involved.
8. **Unbounded request body buffering:** Gated and catch-all handlers read the full body into memory (`await request.body()`) with no built-in payload size limit; large binary/multipart uploads are buffered in RAM.
9. **Non-HTTP/1.1 upgrade protocols:** WebSockets, gRPC, and `Upgrade` handshakes are unsupported (`Connection` and `Upgrade` headers are stripped).
10. **Mid-flight upstream restarts or model swaps:** Active requests fail (`502` or truncated stream) if upstream restarts mid-generation; updated slot counts or `n_ctx` take effect on the next `discover_upstream()` poll (within `reconcile_interval`) and do not preempt already-admitted requests.
11. **Non-`llama.cpp` upstreams:** Upstreams without `llama-server` `/health` (`200`) and `/slots` JSON array schema disable auto-discovery/reconciliation and cause `/health` to report `503`.
12. **Process restart state loss:** In-flight counters, queued requests, `turn_duration_ema`, and Prometheus counters are ephemeral and reset to zero on process restart.
