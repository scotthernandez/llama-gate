# llama-gate

**Token-budget dynamic admission controller and reverse proxy for [`llama.cpp`](https://github.com/ggml-org/llama.cpp) (`llama-server`).**

`llama-gate` prevents KV cache exhaustion and compute contention on multi-slot `llama-server` deployments (`-np >= 2`, `--kv-unified`) with **proxy-side token-budget admission** (`v0.3.0`, the "Basalt" admission model):

- **Token-budget admission:** a request is admitted only when `in_flight_tokens + estimated_tokens <= token_budget` (default `160000`). No upstream topology discovery — the gate never polls `/slots`; it is a transparent passthrough route.
- **Fast lane:** requests whose prompt-token estimate is below `fast_lane_max_tokens` (default `8000`) bypass budget checks entirely (kill switch: `fast_lane_enabled=false`).
- **AIMD concurrency:** admitted concurrency grows/shrinks within `[min_concurrency, max_concurrency]` (default `1..4`) based on inter-token latency (ITL) samples against `itl_ceiling_s` (default `0.035s`).
- **FIFO anti-starvation** queue with dynamic `Retry-After` backpressure: queued requests wait up to `queue_timeout` (default `20s`), then fail fast with an OpenAI-compatible `429`, a dynamic `Retry-After` header, and diagnostic headers (`X-Llama-Gate-Reason`, `X-Llama-Gate-Queue-Depth`, `X-Llama-Gate-Priority-Applied`).
- **Priority lanes:** deferrable jobs (`X-Llama-Gate-Priority: background` or `"x_priority": "background"`) respect `max_background` and can fail fast with `background_queue_timeout=0`.
- **Session-header passthrough:** `session_id` / `x-client-request-id` headers are sanitized (256-char cap) and forwarded upstream for tracing.

The legacy small/deep state machine and `/slots`-derived sizing (`deep_threshold`, `max_parallel_small`, peer-GPU `/slots` sensing) are **deprecated**: the config fields remain loadable for compatibility but no longer influence admission, and no startup/topology discovery runs.

---

## Why `llama-gate`?

When running `llama-server` with continuous batching (`-np 2` or `-np 4`) and a unified KV cache (`--kv-unified`), mixing one massive 70K+ token prompt with concurrent smaller prompts degrades prefill/decode throughput across all slots and can trigger `413` / `500` KV cache allocation failures.

Static concurrency limits (e.g., setting `-np 1` or capping a client semaphore at `1`) sacrifice parallelism for normal short turns, while naive proxy middleware often deadlocks when streaming SSE clients disconnect mid-generation.

`llama-gate` solves this at the HTTP proxy boundary:

- **Proxy-side token-budget admission:** admission is computed from estimated prompt tokens plus in-flight token accounting — no `/slots` discovery, no upstream topology coupling.
- **Leak-proof leases:** releases via guaranteed async generator `finally:` blocks, Starlette `BackgroundTask` fallback, client disconnect detection (`is_disconnected()`), and a monotonic-clock watchdog TTL.
- **Smart `HTTP 429` backpressure:** queues requests up to `queue_timeout`, then fails fast with an OpenAI-compatible `429` JSON error, a dynamic `Retry-After` header computed from an exponential moving average (EMA) of completed turn durations, and diagnostic headers explaining the rejection reason and current queue depth.
- **Configurable gated paths:** defaults to `/v1/chat/completions`, `/v1/completions`, `/completion`, `/v1/messages`, and `/v1/responses` (customizable via `LLAMA_GATE_GATED_PATHS` / `--gated-paths`), while transparently passing through `/v1/models`, `/props`, `/slots`, `/tokenize`, and Web UI assets.
- **Observability with quiet health probes:** exposes `/health` and `/metrics` merging upstream `llama-server` Prometheus metrics with gate counters, while keeping 1 Hz load-balancer `/health` probes silent unless state transitions occur.

---

## Architecture

```mermaid
flowchart LR
    Client["LLM Client / Gateway\n(OpenAI SDK / LiteLLM / Web UI)"]

    subgraph Edge["Optional Front Proxy (HAProxy :1234)"]
        Router["Path ACL Router"]
    end

    subgraph Gate["llama-gate (:1233)"]
        Tokens["Token Estimator\n(~3.3 chars/token)"]
        Controller["BasaltAdmissionGate\n(Token budget + AIMD concurrency + fast lane)"]
        Stream["Streaming Proxy\n(Disconnect Abort + Leak-Proof Release)"]
    end

    Server["llama-server (:1235)\n-np N --kv-unified"]

    Client --> Router
    Router -->|"Completions (/v1/chat/completions, etc.)"| Tokens
    Tokens --> Controller
    Controller --> Stream
    Stream -->|"Admitted HTTP / SSE"| Server
    Router -->|"Static UI, /props, /slots, /tokenize (passthrough)"| Server
    Router -.->|"Failover backup if :1233 unhealthy"| Server
```

See [docs/architecture.md](docs/architecture.md) for the state machine, streaming lifecycle, and `Retry-After` formula, and [docs/SPEC.md](docs/SPEC.md) for the normative specification (config contract, expected behavior, and unmanaged boundaries).

---

## Quick Start

### Requirements

- Python `3.10+`
- A running `llama-server` instance (e.g., on `http://127.0.0.1:1235`)

### Install and Run

```bash
git clone https://github.com/scotthernandez/llama-gate.git
cd llama-gate
python3 -m venv .venv
source .venv/bin/activate
pip install .

# Start in front of llama-server on http://127.0.0.1:1235
llama-gate --host 127.0.0.1 --port 1233 --upstream-url http://127.0.0.1:1235
```

Point your client (or HAProxy) at `http://127.0.0.1:1233`:

```bash
curl -s http://127.0.0.1:1233/health | python3 -m json.tool
```

`/health` reports current gate state (in-flight token accounting, AIMD concurrency, queue depth) and upstream health.

---

## Configuration Summary

All settings can be configured via environment variables (`LLAMA_GATE_*`) or CLI flags (`llama-gate --help`).

| Environment Variable | CLI Flag | Default | Description |
| :--- | :--- | :--- | :--- |
| `LLAMA_GATE_UPSTREAM_URL` | `--upstream-url` | `http://127.0.0.1:1235` | Upstream `llama-server` base URL |
| `LLAMA_GATE_HOST` | `--host` | `127.0.0.1` | Bind host address |
| `LLAMA_GATE_PORT` | `--port` | `1233` | Bind port |
| `LLAMA_GATE_GATED_PATHS` | `--gated-paths` | OpenAI / llama.cpp / Anthropic / Responses paths | Comma-separated completion paths to gate |
| `LLAMA_GATE_TOKEN_BUDGET` | — | `160000` | In-flight token budget; admit only when `in_flight_tokens + estimated <= token_budget` |
| `LLAMA_GATE_MIN_CONCURRENCY` | — | `1` | AIMD concurrency floor |
| `LLAMA_GATE_MAX_CONCURRENCY` | — | `4` | AIMD concurrency ceiling |
| `LLAMA_GATE_ITL_CEILING_S` | — | `0.035` | Inter-token latency ceiling (seconds) for AIMD growth |
| `LLAMA_GATE_FAST_LANE_MAX_TOKENS` | — | `8000` | Requests estimated below this token count bypass budget checks |
| `LLAMA_GATE_FAST_LANE_ENABLED` | — | `true` | Master toggle for the fast lane (`false` disables it entirely) |
| `LLAMA_GATE_QUEUE_TIMEOUT` | `--queue-timeout` | `20.0` | Queue wait timeout (seconds) before returning `429` |
| `LLAMA_GATE_MAX_BACKGROUND` | `--max-background` | `None` | Concurrency cap for `background`-priority requests |
| `LLAMA_GATE_BACKGROUND_QUEUE_TIMEOUT` | `--background-queue-timeout` | `None` | Queue timeout override for background lane (`0` = fail-fast `429`) |
| `LLAMA_GATE_WATCHDOG_TTL` | `--watchdog-ttl` | `300.0` | Stale lease reclamation TTL (seconds) |
| `LLAMA_GATE_CHARS_PER_TOKEN` | `--chars-per-token` | `3.3` | Character-to-token divisor used by the prompt token estimator |
| `LLAMA_GATE_HTTP_LOG_LEVEL` | `--http-log-level` | `WARNING` | `httpx`/`httpcore` log level (silences health-check chatter) |
| `LLAMA_GATE_LOG_LEVEL` | `--log-level` | `INFO` | Application logging verbosity |

**Deprecated (`/slots`-derived, no longer influence admission):** `LLAMA_GATE_DEEP_THRESHOLD` / `--deep-threshold`, `LLAMA_GATE_DEEP_THRESHOLD_RATIO`, `LLAMA_GATE_MAX_SMALL` / `--max-small`, `LLAMA_GATE_PEER_SLOTS_URL`, `LLAMA_GATE_RECONCILE_INTERVAL`, `LLAMA_GATE_OVERRIDE_LOG_INTERVAL`. These remain loadable for compatibility but are ignored by the Basalt admission path; they will be removed in a future release.

For the complete configuration reference (including timeouts, EMA tuning, pool limits, and health-check log filtering), see [docs/configuration.md](docs/configuration.md).

---

## Deployment Options

Ready-to-use deployment templates live in [`deploy/`](deploy/):

- **systemd service:** [`deploy/systemd/llama-gate.service`](deploy/systemd/llama-gate.service) & [`deploy/systemd/llama-gate.env.example`](deploy/systemd/llama-gate.env.example)
- **HAProxy failover frontend:** [`deploy/haproxy/haproxy.cfg`](deploy/haproxy/haproxy.cfg)
- **Docker / Compose:** [`deploy/docker/Dockerfile`](deploy/docker/Dockerfile) & [`deploy/docker/docker-compose.yml`](deploy/docker/docker-compose.yml)
- **LiteLLM `429` retry policy:** [`deploy/litellm/litellm-router-snippet.yaml`](deploy/litellm/litellm-router-snippet.yaml)

See [docs/deployment.md](docs/deployment.md) and [docs/metrics.md](docs/metrics.md) for setup guides and Prometheus alert examples.

> **Note:** the live service on `192.168.1.105` currently runs the installed package at `/opt/llama-gate/venv/bin/llama-gate` (venv reports `0.2.0`); `/opt/llama-gate/llama_gate.py` is a legacy artifact that systemd does not execute. Upgrading that host to `v0.3.0` is a separate deployment step (Basalt migration Phase 3) and is intentionally out of scope for this release's code changes.

---

## Comparison with Alternatives

| Tool / Pattern | Concurrency Model | Strengths | Trade-offs |
| :--- | :--- | :--- | :--- |
| **`llama-gate`** | Token-budget dynamic admission + AIMD concurrency | Isolates heavy prompts automatically; zero lock leaks; `Retry-After` backpressure; drop-in OpenAI/Anthropic proxy | Single upstream `llama-server` per instance |
| **[`paddler`](https://github.com/distantmagic/paddler)** | Cluster slot balancing | Multi-node llama.cpp load balancing and management | Does not isolate deep vs. small prompts on a shared KV cache |
| **[`llama-swap`](https://github.com/mostlygeek/llama-swap)** | Model process swapping | Dynamic model loading/unloading with per-model concurrency | Fixed concurrency per model, not per prompt token budget |
| **Static Router Semaphores** | Fixed `max_parallel_requests` | Built into some gateways (e.g., LiteLLM) | Cannot dynamically switch between `N`-slot parallel and `1`-slot exclusive |

---

## Development and Testing

```bash
pip install -e ".[dev]"
ruff check src tests
pytest -v
```

Core admission, token estimation, and config modules (`gate.py`, `tokens.py`, `config.py`, `metrics.py`) have zero web-framework dependencies and can also be tested with the Python standard library alone (including spec-to-code drift checks):

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_gate.py" -v
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_tokens.py" -v
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_cli_and_config.py" -v
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_spec_conformance.py" -v
```

For formal verification of the admission state machine in [Quint](spec/README.md):

```bash
npx --yes @informalsystems/quint typecheck spec/admission_gate.qnt
npx --yes @informalsystems/quint test spec/admission_gate.qnt
npx --yes @informalsystems/quint run spec/admission_gate.qnt --invariant=safetyInv --max-samples=2000 --max-steps=40
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

---

## License

MIT License — see [LICENSE](LICENSE).