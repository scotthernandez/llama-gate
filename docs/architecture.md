# Architecture

`llama-gate` sits between LLM clients (or a front-end load balancer like HAProxy) and `llama-server` to enforce **token-budget admission control** without introducing proxy deadlocks or head-of-line lock leaks.

---

## 1. Admission State Machine

Incoming inference requests on configured gated endpoints (`LLAMA_GATE_GATED_PATHS`, defaulting to `/v1/chat/completions`, `/v1/completions`, `/completion`, `/v1/messages`, and `/v1/responses`) are classified by `estimate_prompt_tokens()` plus the requested completion budget (`max_tokens` / `max_completion_tokens`):

- **Fast lane (`fast_lane_enabled` and not a thinking/reasoning request):** size estimate `prompt_tokens + max_tokens < fast_lane_max_tokens` (default `8_000`). Admitted immediately, bypassing the token budget and AIMD concurrency machinery entirely (Phase 4 prep for filter-lane retirement). Thinking/reasoning requests never take the fast lane — see `detect_thinking_request()`.
- **Queued request (everything else):** enters the FIFO `waiting_queue` and is admitted only when:
  1. **Idle bypass:** no leases are in flight at all (a solo oversized request — e.g. 165k tokens against a 160k budget — runs instead of 429-looping forever), or
  2. `len(in_flight_leases) < current_concurrency` (the AIMD-controlled limit, section 5), and
  3. `in_flight_tokens + estimated_tokens <= token_budget` (default `160_000`), and
  4. for background requests (`X-Llama-Gate-Priority: background`): no interactive request is waiting ahead of it.

```mermaid
stateDiagram-v2
    [*] --> FastLane: "size < fast_lane_max_tokens & not thinking"
    FastLane --> Released: "Stream done / disconnect / non-stream done"
    [*] --> Queued: "Enqueue (call_id, tokens, lane)"
    Queued --> Rejected429: "elapsed >= queue_timeout"
    Queued --> Cancelled: "Client aborts while queued"
    Queued --> Admitted: "idle | concurrency & budget fit & lane order"
    Admitted --> Released: "Stream done / disconnect / non-stream done"
    Admitted --> Reclaimed: "age > watchdog_ttl"
    Released --> [*]
    Reclaimed --> [*]
    Rejected429 --> [*]
    Cancelled --> [*]
```

### Lane Ordering & Anti-Starvation

The queue is sorted interactive-first, then background, FIFO within each lane (`_try_admit_queue()`). A background request is only admitted when no interactive request is waiting ahead of it, so a backlog of interactive traffic cannot be starved by continuous background arrivals — and background work still drains whenever the interactive queue is empty.

If a queued request times out or is cancelled while waiting, the `finally:`-style cleanup in `acquire()` removes its entry from `waiting_queue` and broadcasts `cond.notify_all()`, immediately re-evaluating the requests behind it.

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

Using `3.3` chars/token errs slightly conservative for mixed prose and code payloads so large prompts cross the token budget safely before saturating KV cache. For the fast-lane size check the estimate is extended by the requested completion budget (`max_tokens` / `max_completion_tokens`), so a short prompt that asks for a long completion is not misclassified as fast-lane traffic.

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

Rather than blocking HTTP clients indefinitely in a long queue (which causes gateway timeouts and blind client retries), `llama-gate` bounds queue waiting to `queue_timeout` (default `20.0s`, overridable per request via `X-Llama-Gate-Queue-Timeout`).

When a queued request times out, `llama-gate` returns `HTTP 429 Too Many Requests` with an integer `Retry-After` header estimated from current budget pressure and queue depth (`_dynamic_retry_after()`):

```text
budget_pressure = in_flight_tokens / token_budget
Retry-After    = max(1, int(base * (1 + budget_pressure + queue_depth * 0.5)))   # base = 1.0s
```

The 429 also carries the gate diagnostic headers documented in section 7 (`X-Llama-Gate-Reason`, `X-Llama-Gate-Queue-Depth`, `X-Llama-Gate-Priority-Applied`). The legacy turn-duration EMA and `retry_after_min_remaining` knobs are no longer consumed by admission (kept loadable for one release; see `docs/configuration.md`).

---

## 5. AIMD Concurrency Control & Watchdog

Admission concurrency is controlled additively-increasing/multiplicative-decreasing style against measured inter-token latency (ITL), with a watchdog as the last-resort lease reclaimer:

1. **AIMD concurrency (`min_concurrency` default `1`, `max_concurrency` default `4`, `itl_ceiling_s` default `0.035`):**
   - The proxy feeds every streamed chunk to `gate.record_token(call_id)`, which samples inter-token latency per lease.
   - Once a lease has >= 3 ITL samples, the mean of the last 3 is compared against `itl_ceiling_s`: below the ceiling the limit grows by 1 (up to `max_concurrency`); at or above it the limit shrinks by 1 (down to `min_concurrency`).
   - Adjustments are rate-limited to at most one per 2s cooldown window to prevent oscillation.
   - TTFT is recorded for observability only and never drives AIMD — TTFT includes prompt prefill and would always violate a ~35ms ITL ceiling.
   - The current limit is exposed in `/health` (`gate.current_concurrency`) and `/metrics` (`llama_gate_current_concurrency`).
2. **Watchdog TTL (`watchdog_ttl`, default `300s`):** A background task checks every 30s and reclaims leases whose monotonic age exceeds `watchdog_ttl`, returning their tokens to the budget and waking waiters. Reclaims are counted in `llama_gate_reclaimed_leases_total`.

There is no upstream topology discovery or reconciliation: Basalt exposes no `/slots` endpoint, so all admission state is proxy-side (see `docs/SPEC.md` LG-ADM-01). The legacy `/slots`-derived settings remain loadable but unused for one release (see `docs/configuration.md`).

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
