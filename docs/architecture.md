# Architecture

`llama-gate` sits between LLM clients (or a front-end load balancer like HAProxy) and `llama-server` to enforce **token-budget admission control** without introducing proxy deadlocks or head-of-line lock leaks.

---

## 1. Admission State Machine

Incoming inference requests on configured gated endpoints (`LLAMA_GATE_GATED_PATHS`, defaulting to `/v1/chat/completions`, `/v1/completions`, `/completion`, `/v1/messages`, and `/v1/responses`) are classified by `estimate_prompt_tokens()`:

- **Small request (`tokens < deep_threshold`):**
  Can be admitted immediately if:
  1. `active_deep == 0`
  2. `active_small < max_parallel_small`
  3. No deep request is waiting ahead of it in `waiting_queue[:idx]`.
- **Deep request (`tokens >= deep_threshold`):**
  Requires **solitary exclusive access** and can be admitted only when:
  1. It is at the head of the queue (`idx == 0`)
  2. `active_deep == 0` and `active_small == 0`.

```mermaid
stateDiagram-v2
    [*] --> Queued: "Enqueue (call_id, is_deep)"
    Queued --> Rejected429: "elapsed >= queue_timeout"
    Queued --> Cancelled: "Client aborts while queued"
    Queued --> AdmittedSmall: "not is_deep & active_deep==0 & active_small<max & no deep ahead"
    Queued --> AdmittedDeep: "is_deep & idx==0 & active_deep==0 & active_small==0"
    AdmittedSmall --> Released: "Stream done / disconnect / non-stream done"
    AdmittedDeep --> Released: "Stream done / disconnect / non-stream done"
    AdmittedSmall --> Reclaimed: "age > watchdog_ttl"
    AdmittedDeep --> Reclaimed: "age > watchdog_ttl"
    Released --> [*]
    Reclaimed --> [*]
    Rejected429 --> [*]
    Cancelled --> [*]
```

### FIFO Anti-Starvation

If `small_1` is running on slot 0 and `deep_1` arrives, `deep_1` enters `waiting_queue` at index 0 and waits for `small_1` to finish. If `small_2` arrives afterward, `small_2` sees `deep_1` ahead of it (`has_deep_ahead == True`) and waits behind `deep_1` instead of sneaking into slot 1 and indefinitely postponing `deep_1`.

If `deep_1` times out or is cancelled while waiting, `finally:` removes `deep_1` from `waiting_queue` and broadcasts `cond.notify_all()`, immediately unblocking queued small requests behind it.

---

## 2. Token Estimation Heuristic

Full tokenizer execution per request adds latency and requires model-specific tokenizer artifacts. `estimate_prompt_tokens()` instead runs a fast, synchronous character-length heuristic (`int(total_chars / 3.3)` by default):

- Respects an explicit non-negative integer `x_tokens` field in the JSON body when callers already know exact prompt token counts.
- Counts characters across:
  - Chat `messages` (`content` strings, multipart `text` / `input_text` blocks, and serialized `tool_calls`)
  - Top-level `system` prompts (Anthropic Messages API)
  - Top-level `tools` schemas
  - Legacy `prompt` strings or string arrays
  - Responses API `input` payloads

Using `3.3` chars/token errs slightly conservative for mixed prose and code payloads so large prompts cross `deep_threshold` safely before saturating KV cache.

---

## 3. Streaming Lifecycle & Leak-Proof Release

Streaming proxies commonly leak concurrency permits if a response generator is wrapped lazily or an upstream call errors before iteration begins. `llama-gate` avoids these failure modes:

1. **Upstream connect before response creation:** `await client.send(upstream_req, stream=True)` executes *before* constructing `StreamingResponse`. If upstream raises `httpx.HTTPError`, the slot is released immediately and the client receives `502 Bad Gateway`. If upstream returns `4xx`/`5xx`, the exact upstream HTTP status and body are propagated instead of masking them as `200 OK`.
2. **Active disconnect polling:** Inside the async chunk generator, `await request.is_disconnected()` checks whether the client dropped the socket. When true, the generator breaks immediately and closes `upstream_resp`, causing `llama-server` to abort generation cleanly.
3. **Double-guarded idempotent release:** Both the generator's `finally:` block and Starlette's `BackgroundTask(gate.release, call_id)` invoke `gate.release(call_id)`. Because `release()` checks membership in `in_flight` under the condition lock, duplicate calls are safe no-ops and counters never underflow.
4. **No gzip buffering:** `GZipMiddleware` is intentionally omitted so SSE `data:` chunks flush immediately without compression buffering delays.
5. **Hop-by-hop header hygiene:** Standard RFC 7230 §6.1 hop-by-hop headers (plus any header names listed in `Connection`) are stripped on both request and response forwarding.

---

## 4. Dynamic `Retry-After` & Backpressure

Rather than blocking HTTP clients indefinitely in a long queue (which causes gateway timeouts and blind client retries), `llama-gate` bounds queue waiting to `queue_timeout` (default `20.0s`).

Every completed slot release updates an exponential moving average of turn duration using `time.monotonic()` (all parameters configurable via `LLAMA_GATE_EMA_*` and `LLAMA_GATE_RETRY_AFTER_*`):

```text
EMA_turn = (1 - ema_alpha) * EMA_turn + ema_alpha * max(ema_min_duration, duration)
```

When a queued request times out, `llama-gate` returns `HTTP 429 Too Many Requests` with a clamped integer `Retry-After` header:

```text
next_slot_free = min(max(retry_after_min_remaining, EMA_turn - elapsed) for active leases)
estimated_wait = next_slot_free + (queue_depth / max(1, max_parallel_small)) * EMA_turn
Retry-After    = clamp(estimated_wait, retry_after_min, retry_after_max)
```

By default, `ema_seed=10.0`, `ema_alpha=0.15`, `ema_min_duration=0.5`, `retry_after_min_remaining=2.0`, and `Retry-After` is clamped to `[5, 60]` seconds.

---

## 5. Watchdog & Physical `/slots` Reconciliation

Two complementary safety nets protect against unexpected anomalies:

1. **Watchdog TTL (`watchdog_ttl`, default `300s`):** On every `acquire()` and every periodic reconciliation tick, leases whose monotonic age exceeds `watchdog_ttl` are reclaimed and counted in `llama_gate_reclaimed_leases_total`.
2. **Background Discovery, Override Auditing & Ground-Truth Reconciliation (`reconcile_interval`, default `15s`):**
   - Queries upstream `GET /slots`.
   - Updates `max_parallel_small` (unless `LLAMA_GATE_MAX_SMALL` / `--max-small` was explicitly set) and `deep_threshold` (`int(n_ctx * deep_threshold_ratio)` unless `LLAMA_GATE_DEEP_THRESHOLD` / `--deep-threshold` was explicitly set), waking queued waiters if capacity increased.
   - Records discovered topology and audits active explicit overrides against `/slots` at startup, on upstream topology changes, and once per `override_log_interval` (default `86400s` / daily) so accidental configuration drift stands out clearly in logs and `/health`.
   - If physical `/slots` reports zero slots processing (`is_processing == False`) and `in_flight` is empty while counters remain non-zero, resets counters to `0`, increments `llama_gate_reconciliations_total`, and wakes waiters.

---

## 6. HAProxy Failover Topology

In production deployments, HAProxy typically fronts `llama-server` on the canonical API port (e.g., `:1234`):

- Completion paths (`/v1/chat/completions`, `/v1/completions`, `/completion`, `/v1/messages`, `/v1/responses`) route to `llama-gate` (`:1233`) with `option httpchk GET /health`.
- Static Web UI assets, `/props`, `/slots`, `/tokenize`, and `/metrics` route straight to `llama-server` (`:1235`).
- If `llama-gate` stops or fails health checks, HAProxy automatically falls back to the backup `llama-server` backend (`:1235`) so inference remains reachable during maintenance or upgrades.

---

## 7. Header Contract

### Inbound headers honored

| Header | Behavior |
| --- | --- |
| `session_id` | Case-insensitive; case-variant duplicates collapse to one canonical header. Values are sanitized: control-character values are dropped (treated as absent), surrounding whitespace is stripped, and values are capped at 256 characters. If absent or empty after sanitization, the gate injects a deterministic fallback `gate-sess-<sha256[:16]>` derived from `Authorization` / `x-api-key` (else the source address), so the same caller keeps one upstream session across requests. |
| `x-client-request-id` | Case-insensitive; at most one non-empty value is forwarded (same sanitization as `session_id`: control-character values are dropped, capped at 256 characters). If absent, no fallback is generated — the header is simply not forwarded. |
| `X-Llama-Gate-Priority` | `background` enters the background lane (gated completion paths only; see `LG-ADM-08`). |
| `X-Llama-Gate-Queue-Timeout` | Per-request queue-timeout override (gated completion paths only). |

### Forwarding & echo

- All other request headers are forwarded upstream after filtering: RFC 7230 hop-by-hop headers, `Connection`-nominated headers, per-hop payload/routing headers (`Content-Length`, `Content-Encoding`, `Host`), and any `x-llama-gate-*` are stripped.
- Upstream response headers are returned to the client after the same filtering; successful streaming responses (status < 400) add `Cache-Control: no-cache` and `X-Accel-Buffering: no` unless upstream already set them.
- The gate echoes the gate-resolved `session_id` — and `x-client-request-id` when one was forwarded — back on every response class: successful gated responses (streaming and non-streaming), passthrough responses, admission 429 rejections, and 502 upstream errors. The gate-resolved value is authoritative: it overwrites any `session_id` / `x-client-request-id` echoed by upstream, so clients can always correlate a response with the session the gate actually used.

### Gate-generated 429 diagnostics

Admission rejections (`HTTP 429`) always carry:

- `X-Llama-Gate-Reason: admission_timeout`
- `X-Llama-Gate-Queue-Depth`: current waiter count (integer >= 0)
- `X-Llama-Gate-Priority-Applied`: `interactive` or `background`
- plus the dynamic `Retry-After` from section 4.

**Precedence rule:** these headers are gate-owned. `filter_headers()` strips `x-llama-gate-*` in both proxy directions and the 429 headers dict is built fresh, so gate values always win — client-supplied or upstream `x-llama-gate-*` can neither spoof nor override them. Passthrough routes (`/v1/models`, `/props`, etc.) apply the same policy: client-supplied gate headers are stripped before forwarding, upstream gate headers are stripped before echoing, and the gate never adds or overwrites `x-llama-gate-*` headers there.

A 429 returned by the upstream server itself passes through with the usual session echo but no gate diagnostics — any upstream-supplied `X-Llama-Gate-*` headers are stripped; those headers appear only on gate admission rejections.
