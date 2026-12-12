# `llama-gate` Specification (`v0.2.0`)

This specification defines the configuration contract, normative runtime behavior, and explicit undefined/unmanaged boundaries for `llama-gate`.

---

## 1. Scope & Execution Model

`llama-gate` is a **single-process, single-upstream** HTTP/1.1 reverse proxy and token-budget admission controller designed for `llama.cpp` (`llama-server` running `-np >= 2`).

- **Unit of isolation:** Prompt size classification (`small` vs. `deep`) per admitted HTTP `POST` request on configured gated endpoints.
- **State residency:** All queues, in-flight leases, EMA statistics, and discovery snapshots live strictly in process memory (`asyncio` single event loop).
- **Executable verification:** Formal admission safety invariants are modeled in [`spec/admission_gate.qnt`](../spec/admission_gate.qnt), while doc/config/metric parity and requirement traceability are machine-checked in [`tests/test_spec_conformance.py`](../tests/test_spec_conformance.py).

---

## 2. Configuration Contract

### 2.1 Precedence & Validation

- **`LG-CFG-01` (Precedence Order):** Configuration resolves from highest to lowest precedence as:
  1. CLI flags (`--port`, `--deep-threshold`, `--max-small`, etc.)
  2. Environment variables (`LLAMA_GATE_*`)
  3. Upstream `GET /slots` auto-discovery (applies to `max_parallel_small` and `deep_threshold` unless pinned by #1 or #2)
  4. Built-in defaults
- **`LG-CFG-02` (Fail-Fast Validation):** `GateConfig.validate()` executes at initialization. Unparseable integers/floats/booleans or constraint violations (including empty `gated_paths`, malformed paths, or reserved endpoints `/health`, `/metrics`, `/slots`) raise `ValueError` (and cause the CLI to exit non-zero) before binding a socket.
- **`LG-CFG-03` (Explicit Override Pinning):** Supplying `LLAMA_GATE_MAX_SMALL` or `--max-small` sets `max_small_explicit = True`. Supplying `LLAMA_GATE_DEEP_THRESHOLD` or `--deep-threshold` sets `deep_threshold_explicit = True`.

### 2.2 Parameters & Validation Bounds

#### Routing & Server

| Parameter (`GateConfig`) | Env Var | CLI Flag | Default | Validation Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `upstream_url` | `LLAMA_GATE_UPSTREAM_URL` | `--upstream-url` | `http://127.0.0.1:1235` | Valid `http://` or `https://` URL with non-empty host; trailing `/` stripped |
| `host` | `LLAMA_GATE_HOST` | `--host` | `127.0.0.1` | Non-empty after stripping whitespace |
| `port` | `LLAMA_GATE_PORT` | `--port` | `1233` | Integer in `1..65535` |
| `gated_paths` | `LLAMA_GATE_GATED_PATHS` | `--gated-paths` | `/v1/chat/completions`, `/v1/completions`, `/completion`, `/v1/messages`, `/v1/responses` | Non-empty tuple (deduplicated, order-preserved); each path starts with `/`, has no whitespace, and is not `/health`, `/metrics`, or `/slots` |
| — | — | `--access-log` | `False` | Boolean flag (CLI only; enables uvicorn per-request access logging) |

#### Admission & Token Budget

| Parameter (`GateConfig`) | Env Var | CLI Flag | Default | Validation Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `token_budget` | `LLAMA_GATE_TOKEN_BUDGET` | — | `160000` | Integer `> 0` (in-flight token budget; Basalt proxy-side admission) |
| `min_concurrency` | `LLAMA_GATE_MIN_CONCURRENCY` | — | `1` | Integer `>= 1` (AIMD concurrency floor) |
| `max_concurrency` | `LLAMA_GATE_MAX_CONCURRENCY` | — | `4` | Integer `>= 1` and `>= min_concurrency` (AIMD concurrency ceiling) |
| `itl_ceiling_s` | `LLAMA_GATE_ITL_CEILING_S` | — | `0.035` | Float `> 0` (inter-token latency ceiling in seconds for AIMD growth) |
| `fast_lane_max_tokens` | `LLAMA_GATE_FAST_LANE_MAX_TOKENS` | — | `8000` | Integer `>= 0` (requests estimated below this bypass budget checks) |
| `deep_threshold` | `LLAMA_GATE_DEEP_THRESHOLD` | `--deep-threshold` | `50000` (or auto) | Integer `> 0` — **deprecated** (`/slots`-derived; unused under Basalt admission) |
| `deep_threshold_explicit` | — | — | `False` | Boolean; `True` when `LLAMA_GATE_DEEP_THRESHOLD` or `--deep-threshold` is supplied |
| `deep_threshold_ratio` | `LLAMA_GATE_DEEP_THRESHOLD_RATIO` | `--deep-threshold-ratio` | `0.38` | Float in `(0.0, 1.0]` |
| `max_parallel_small` | `LLAMA_GATE_MAX_SMALL` | `--max-small` | `2` (or auto) | Integer `> 0` |
| `max_small_explicit` | — | — | `False` | Boolean; `True` when `LLAMA_GATE_MAX_SMALL` or `--max-small` is supplied |
| `default_n_ctx` | `LLAMA_GATE_DEFAULT_N_CTX` | — | `131072` | Integer `> 0` (fallback if `/slots[0].n_ctx` missing/invalid) |
| `chars_per_token` | `LLAMA_GATE_CHARS_PER_TOKEN` | `--chars-per-token` | `3.3` | Float `> 0` |

#### Queue, Watchdog & EMA Backpressure

| Parameter (`GateConfig`) | Env Var | CLI Flag | Default | Validation Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `queue_timeout` | `LLAMA_GATE_QUEUE_TIMEOUT` | `--queue-timeout` | `20.0` | Float `> 0` (seconds) |
| `queue_poll_interval` | `LLAMA_GATE_QUEUE_POLL_INTERVAL` | — | `1.0` | Float `> 0` (max condition wait slice in seconds) |
| `max_background` | `LLAMA_GATE_MAX_BACKGROUND` | `--max-background` | `None` | `None` (unbounded) or integer `> 0`; `"0"`, `"none"`, `"null"`, `""` parse as `None` |
| `background_reserve_slots` | `LLAMA_GATE_BACKGROUND_RESERVE_SLOTS` | `--background-reserve-slots` | `0` | Integer `>= 0` (interactive small slots kept clear of background admission) |
| `background_queue_timeout` | `LLAMA_GATE_BACKGROUND_QUEUE_TIMEOUT` | `--background-queue-timeout` | `None` | `None` (inherit `queue_timeout`) or float `>= 0` (`0.0` fails fast with HTTP `429`) |
| `peer_slots_url` | `LLAMA_GATE_PEER_SLOTS_URL` | `--peer-slots-url` | `None` | `None` or valid `http://`/`https://` peer `/slots` URL (`""`/`"none"`/`"null"` parse as `None`) |
| `watchdog_ttl` | `LLAMA_GATE_WATCHDOG_TTL` | `--watchdog-ttl` | `300.0` | Float `> 0` (seconds) |
| `reconcile_interval` | `LLAMA_GATE_RECONCILE_INTERVAL` | `--reconcile-interval` | `15.0` | Float `>= 0` (`0` disables periodic loop) |
| `retry_after_min` | `LLAMA_GATE_RETRY_AFTER_MIN` | `--retry-after-min` | `5.0` | Float `> 0` |
| `retry_after_max` | `LLAMA_GATE_RETRY_AFTER_MAX` | `--retry-after-max` | `60.0` | Float `>= retry_after_min` |
| `retry_after_min_remaining` | `LLAMA_GATE_RETRY_AFTER_MIN_REMAINING` | — | `2.0` | Float `>= 0` |
| `ema_seed` | `LLAMA_GATE_EMA_SEED` | — | `10.0` | Float `> 0` (seconds) |
| `ema_alpha` | `LLAMA_GATE_EMA_ALPHA` | — | `0.15` | Float in `(0.0, 1.0]` |
| `ema_min_duration` | `LLAMA_GATE_EMA_MIN_DURATION` | — | `0.5` | Float `> 0` (seconds) |

#### Upstream HTTP Client & Timeouts

| Parameter (`GateConfig`) | Env Var | CLI Flag | Default | Validation Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `connect_timeout` | `LLAMA_GATE_CONNECT_TIMEOUT` | `--connect-timeout` | `5.0` | Float `> 0` (seconds) |
| `read_timeout` | `LLAMA_GATE_READ_TIMEOUT` | `--read-timeout` | `None` | `None` (unbounded) or float `> 0`; `"0"`, `"0.0"`, `"none"`, `"null"`, `""` parse as `None` |
| `probe_timeout` | `LLAMA_GATE_PROBE_TIMEOUT` | `--probe-timeout` | `2.0` | Float `> 0` (`/health`, `/metrics`, `/slots`, reconcile) |
| `discovery_timeout` | `LLAMA_GATE_DISCOVERY_TIMEOUT` | `--discovery-timeout` | `3.0` | Float `> 0` (`/slots` discovery) |
| `max_connections` | `LLAMA_GATE_MAX_CONNECTIONS` | — | `128` | Integer `> 0` |
| `max_keepalive_connections` | `LLAMA_GATE_MAX_KEEPALIVE_CONNECTIONS` | — | `64` | Integer `>= 0` |

#### Logging & Override Auditing

| Parameter (`GateConfig`) | Env Var | CLI Flag | Default | Validation Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `log_level` | `LLAMA_GATE_LOG_LEVEL` | `--log-level` | `INFO` | One of `CRITICAL`, `ERROR`, `WARNING`, `INFO`, `DEBUG` (case-insensitive) |
| `http_log_level` | `LLAMA_GATE_HTTP_LOG_LEVEL` | `--http-log-level` | `WARNING` | One of `CRITICAL`, `ERROR`, `WARNING`, `INFO`, `DEBUG` (applied to `httpx`, `httpcore`) |
| `log_health_checks` | `LLAMA_GATE_LOG_HEALTH_CHECKS` | `--log-health-checks` | `False` | Boolean (`1/true/yes/on` vs `0/false/no/off`); keeps `GET /health 200` in `uvicorn.access` |
| `override_log_interval` | `LLAMA_GATE_OVERRIDE_LOG_INTERVAL` | `--override-log-interval` | `86400.0` | Float `>= 0` (`0` disables periodic override reminders) |

---

## 3. Expected Behavior (Normative Guarantees)

### 3.1 Prompt Classification (`estimate_prompt_tokens`)
- **`LG-TOK-01` (`x_tokens` Precedence):** If JSON body field `x_tokens` is a non-negative `int` (excluding `bool`), it is returned verbatim.
- **`LG-TOK-02` (Heuristic Field Coverage):** Otherwise, characters are summed across `messages[*].content` (strings or multipart `"text"`, `"input_text"`, or nested `"content"` up to depth 8), non-empty `messages[*].tool_calls`, top-level `system`, non-empty `tools`, `prompt` (string or list of strings), and `input` (string or structured text blocks), returning `int(total_chars / chars_per_token)`.
- **`LG-TOK-03` (Malformed Payload Fallback):** Malformed or non-object request bodies do **not** fail in the gate; they estimate `0` tokens (`small`), default `stream=False`, and forward raw bytes unchanged to upstream.
- Classification: `is_deep = (tokens >= deep_threshold)`.

### 3.2 Admission Control & Anti-Starvation (`DynamicAdmissionGate`)
- **`LG-ADM-01` (Small Concurrency):** Small requests (`not is_deep`) are admitted iff `active_deep == 0`, `active_small < max_parallel_small`, and no `is_deep` entry precedes them in `waiting_queue[:idx]`.
- **`LG-ADM-02` (Deep Solitary Exclusivity):** Deep requests (`is_deep`) are admitted iff `idx == 0`, `active_deep == 0`, and `active_small == 0`, guaranteeing mutual exclusion with all other work.
- **`LG-ADM-03` (FIFO Anti-Starvation):** Every arriving gated request enters `waiting_queue` in arrival order; small requests arriving behind a queued deep request never bypass it.
- **`LG-ADM-04` (Bounded Queue Timeout & `429` Backpressure):** Using `time.monotonic()`, if `elapsed >= queue_timeout` without admission, `metrics_timeouts_total` increments, the waiter is removed, remaining waiters are notified, and `llama-gate` returns **HTTP `429`** with clamped integer header `Retry-After` (`[retry_after_min, retry_after_max]`) and OpenAI-style JSON error payload `{"error": {"type": "rate_limit_error", "code": 429, "retry_after": <int>, ...}}`.
- **`LG-ADM-05` (Cancellation Cleanup):** Cancelling a queued request removes its entry from `waiting_queue` in `finally:` and calls `cond.notify_all()` so subsequent queued requests cannot stall.
- **`LG-ADM-06` (Idempotent Release & EMA Update):** `release(call_id)` is strictly idempotent (`False` if already released or reclaimed, never underflowing counters) and updates `turn_duration_ema = (1 - ema_alpha) * ema + ema_alpha * max(ema_min_duration, clock() - lease_t)`.
- **`LG-ADM-07` (Topology Shrink Non-Preemption):** If `/slots` shrinks `max_parallel_small` while small requests are active, already-admitted leases are not preempted and no *new* small request is admitted while `active_small >= max_parallel_small`.
- **`LG-ADM-08` (Priority Lanes & Background Slot Reservation):** Requests carrying `X-Llama-Gate-Priority: background` (or JSON `"x_priority": "background"`) enter the background lane; optional `X-Llama-Gate-Queue-Timeout` (or JSON `"x_queue_timeout"`) overrides queue timeout (`>= 0.0`, excluding booleans), and `X-Llama-Gate-*` headers plus `x_priority`/`x_queue_timeout` JSON keys are stripped before forwarding upstream. Queued interactive requests preempt queued background requests. Background admission requires no interactive waiter in `waiting_queue`, `not peer_busy`, `active_background < max_background` (when set), and `active_small < max(1, max_parallel_small - background_reserve_slots)` for small requests (yielding `HTTP 429` immediately when `background_queue_timeout=0.0` and admission is blocked).

### 3.3 HTTP Proxying & Streaming Lifecycle
- **`LG-STR-01` (Gated vs. Passthrough Routing):** Only `POST` requests matching `gated_paths` enter admission control; all other methods/paths (`GET /v1/models`, `/props`, `/tokenize`, Web UI assets, etc.) pass through directly to `upstream_url` preserving path and query string.
- **`LG-STR-02` (Header Hygiene & Unbuffered SSE):** All RFC 7230 §6.1 hop-by-hop headers, `content-length`, `content-encoding`, `host`, and any headers nominated in `Connection` are stripped on both request and response forwarding; `GZipMiddleware` is never attached.
- **`LG-STR-03` (Streaming Connect, Error Propagation & Dual Release):** For `stream: true`, `client.send(..., stream=True)` runs before returning `StreamingResponse` so upstream HTTP `4xx`/`5xx` status codes and headers propagate verbatim (successful `< 400` responses set `Cache-Control: no-cache` and `X-Accel-Buffering: no`). `request.is_disconnected()` aborts upstream iteration, and both generator `finally:` and Starlette `BackgroundTask(gate.release, call_id)` release the lease.
- **`LG-STR-04` (Upstream Failure Isolation):** `httpx.HTTPError` during streaming connect, non-streaming completion, `/slots`, or catch-all passthrough returns **HTTP `502`** JSON and immediately releases any held gate lease.

### 3.4 Discovery, Override Auditing, Watchdog & Reconciliation
- **`LG-OPS-01` (Topology Auto-Discovery):** `discover_upstream()` probes `GET /slots` (`discovery_timeout`) at startup and every `reconcile_interval`, updating `max_parallel_small` (unless `max_small_explicit`) and `deep_threshold` (`max(1, int(n_ctx * deep_threshold_ratio))` unless `deep_threshold_explicit`), waking queued waiters on any change.
- **`LG-OPS-02` (Startup, Change & Daily Override Auditing):** Whenever `(slots, n_ctx, max_parallel_small, deep_threshold)` changes (including first discovery) and periodically every `override_log_interval` seconds (`86400s` default; `0` disables), explicit overrides are compared against discovered values (`WARNING` on mismatch, `INFO` on match). If `/slots` is unreachable on startup while overrides are active, pending overrides are logged at `INFO`.
- **`LG-OPS-03` (Watchdog Lease Reclamation):** On every `acquire()` and `reconcile_active_slots()` tick, leases whose monotonic age exceeds `watchdog_ttl` are reclaimed (`metrics_reclaimed_total += 1`, `WARNING` logged, active counter decremented).
- **`LG-OPS-04` (Idle Physical Reconciliation):** `reconcile_active_slots()` resets leaked `active_small`/`active_deep` counters to `0` (`metrics_reconciliations_total += 1`) iff upstream `/slots` reports zero `is_processing` slots **and** `in_flight` is empty; tracked in-flight leases are never wiped.
- **`LG-OPS-05` (Peer-GPU Contention Sensor):** When `peer_slots_url` is configured, `probe_peer_slots()` polls that peer `/slots` endpoint at startup and inside `reconcile_active_slots()`, setting `peer_busy = True` whenever any peer slot has `is_processing = True` (blocking background-lane admission without blocking interactive requests) and failing open to `peer_busy = False` on errors or non-`200` responses, waking waiting callers on recovery.

### 3.5 Observability & Quiet Health Checks
- **`LG-OBS-01` (`/health` Snapshot & Transition Logging):** `GET /health` probes upstream `/health` (`probe_timeout`), returning `200` (`{"status": "ok", "gate": snapshot, "upstream": "healthy"}` including `discovered` and `overrides`) or `503`. State transitions log `WARNING` (to unhealthy) or `INFO` (recovery to `ok`) once; steady-state probes log at `DEBUG` only.
- **`LG-OBS-02` (Merged Prometheus `/metrics`):** `GET /metrics` fetches upstream `/metrics` (`probe_timeout`, fail-open) and appends `llama_gate_*` exposition metrics (`text/plain; version=0.0.4; charset=utf-8`):
  - `llama_gate_active_slots` (`mode="small"|"deep"`)
  - `llama_gate_active_background_slots`
  - `llama_gate_peer_busy`
  - `llama_gate_waiting_requests`
  - `llama_gate_requests_total` (`mode="small"|"deep"`)
  - `llama_gate_reclaimed_leases_total`
  - `llama_gate_queue_timeouts_total`
  - `llama_gate_reconciliations_total`
  - `llama_gate_deep_threshold_tokens`
  - `llama_gate_max_parallel_small`
  - `llama_gate_turn_duration_ema_seconds`
- **`LG-OBS-03` (Quiet Health-Check Filtering):** `httpx`/`httpcore` default to `WARNING` (`http_log_level`), and `HealthCheckAccessFilter` suppresses `GET /health 200` records from `uvicorn.access` unless `log_health_checks=True`.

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
