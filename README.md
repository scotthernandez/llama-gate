# llama-gate

**Token-budget dynamic admission controller and reverse proxy for [`llama.cpp`](https://github.com/ggml-org/llama.cpp) (`llama-server`).**

`llama-gate` prevents KV cache exhaustion and compute contention on multi-slot `llama-server` deployments (`-np >= 2`, `--kv-unified`) by classifying incoming requests by estimated prompt token count:

- **Small / interactive turns (`tokens < deep_threshold`)** run **concurrently** up to `max_parallel_small` slots.
- **Deep turns (`tokens >= deep_threshold`)** acquire **solitary exclusive access** (all other slots drain before the deep turn runs, and new requests queue until it completes).
- **FIFO anti-starvation** ensures waiting deep requests are never starved by continuous streams of small requests.
- **Priority lanes & peer-GPU contention sensing (`v0.2.0`)** allow deferrable jobs (`X-Llama-Gate-Priority: background` or `"x_priority": "background"`) to yield queued slots to interactive requests, respect `--max-background` and `--background-reserve-slots`, fail fast with `--background-queue-timeout 0`, and pause automatically when a peer GPU `/slots` endpoint (`--peer-slots-url`) is busy.

---

## Why `llama-gate`?

When running `llama-server` with continuous batching (`-np 2` or `-np 4`) and a unified KV cache (`--kv-unified`), mixing one massive 70K+ token prompt with concurrent smaller prompts degrades prefill/decode throughput across all slots and can trigger `413` / `500` KV cache allocation failures.

Static concurrency limits (e.g., setting `-np 1` or capping a client semaphore at `1`) sacrifice parallelism for normal short turns, while naive proxy middleware often deadlocks when streaming SSE clients disconnect mid-generation.

`llama-gate` solves this at the HTTP proxy boundary:

- **Auto-discovery & override auditing:** Reads slot count (`max_parallel_small`) and context size (`n_ctx`) from `/slots` on startup, respects explicit overrides, and logs any mismatch between overrides and discovered hardware values at startup, on topology changes, and once per day.
- **Leak-proof slot leases:** Releases slots via guaranteed async generator `finally:` blocks, Starlette `BackgroundTask` fallback, client disconnect detection (`is_disconnected()`), a monotonic-clock watchdog TTL, and periodic physical `/slots` reconciliation.
- **Smart `HTTP 429` backpressure:** Queues requests up to `queue_timeout` (default `20s`), then fails fast with an OpenAI-compatible `429` JSON error and a dynamic `Retry-After` header computed from an exponential moving average (EMA) of completed turn durations and current queue depth.
- **Configurable gated paths:** Defaults to `/v1/chat/completions`, `/v1/completions`, `/completion`, `/v1/messages`, and `/v1/responses` (customizable via `LLAMA_GATE_GATED_PATHS` / `--gated-paths`), while transparently passing through `/v1/models`, `/props`, `/slots`, `/tokenize`, and Web UI assets.
- **Observability with quiet health probes:** Exposes `/health` (with active discovery & override status) and `/metrics` merging upstream `llama-server` Prometheus metrics with gate counters, while keeping 1 Hz load-balancer `/health` probes silent unless state transitions occur.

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
        Controller["DynamicAdmissionGate\n(Small N-way / Deep 1-way FIFO)"]
        Stream["Streaming Proxy\n(Disconnect Abort + Leak-Proof Release)"]
    end

    Server["llama-server (:1235)\n-np N --kv-unified"]

    Client --> Router
    Router -->|"Completions (/v1/chat/completions, etc.)"| Tokens
    Tokens --> Controller
    Controller --> Stream
    Stream -->|"Admitted HTTP / SSE"| Server
    Router -->|"Static UI, /props, /slots, /tokenize"| Server
    Router -.->|"Failover backup if :1233 unhealthy"| Server
    Controller -.->|"Periodic /slots discovery & reconcile"| Server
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

```json
{
  "status": "ok",
  "gate": {
    "active_small": 0,
    "active_deep": 0,
    "waiting_queue_depth": 0,
    "deep_threshold": 49807,
    "max_parallel_small": 2,
    "discovered": {
      "slots": 2,
      "n_ctx": 131072,
      "deep_threshold": 49807
    },
    "overrides": {}
  },
  "upstream": "healthy"
}
```

---

## Configuration Summary

All settings can be configured via environment variables (`LLAMA_GATE_*`) or CLI flags (`llama-gate --help`). Explicit flags/env vars take precedence over `/slots` auto-discovery.

| Environment Variable | CLI Flag | Default | Description |
| :--- | :--- | :--- | :--- |
| `LLAMA_GATE_UPSTREAM_URL` | `--upstream-url` | `http://127.0.0.1:1235` | Upstream `llama-server` base URL |
| `LLAMA_GATE_HOST` | `--host` | `127.0.0.1` | Bind host address |
| `LLAMA_GATE_PORT` | `--port` | `1233` | Bind port |
| `LLAMA_GATE_GATED_PATHS` | `--gated-paths` | OpenAI / llama.cpp / Anthropic / Responses paths | Comma-separated completion paths to gate |
| `LLAMA_GATE_DEEP_THRESHOLD` | `--deep-threshold` | Auto (`0.38 * n_ctx`) or `50000` | Prompt token cutoff for solitary deep mode |
| `LLAMA_GATE_DEEP_THRESHOLD_RATIO` | `--deep-threshold-ratio` | `0.38` | Fraction of `n_ctx` used when auto-discovering threshold |
| `LLAMA_GATE_MAX_SMALL` | `--max-small` | Auto (`/slots` count) or `2` | Maximum concurrent small requests |
| `LLAMA_GATE_QUEUE_TIMEOUT` | `--queue-timeout` | `20.0` | Queue wait timeout (seconds) before returning `429` |
| `LLAMA_GATE_MAX_BACKGROUND` | `--max-background` | `None` | Concurrency cap for `background`-priority requests |
| `LLAMA_GATE_BACKGROUND_RESERVE_SLOTS` | `--background-reserve-slots` | `0` | Small slots reserved exclusively for interactive turns |
| `LLAMA_GATE_BACKGROUND_QUEUE_TIMEOUT` | `--background-queue-timeout` | `None` | Queue timeout override for `background` lane (`0` = fail-fast `429`) |
| `LLAMA_GATE_PEER_SLOTS_URL` | `--peer-slots-url` | `None` | Peer `/slots` URL to pause background work when peer GPU is busy |
| `LLAMA_GATE_WATCHDOG_TTL` | `--watchdog-ttl` | `300.0` | Stale lease reclamation TTL (seconds) |
| `LLAMA_GATE_RECONCILE_INTERVAL` | `--reconcile-interval` | `15.0` | Background `/slots` poll interval (`0` disables) |
| `LLAMA_GATE_OVERRIDE_LOG_INTERVAL` | `--override-log-interval` | `86400.0` | Periodic override audit reminder interval (`0` disables) |
| `LLAMA_GATE_HTTP_LOG_LEVEL` | `--http-log-level` | `WARNING` | `httpx`/`httpcore` log level (silences health-check chatter) |
| `LLAMA_GATE_LOG_LEVEL` | `--log-level` | `INFO` | Application logging verbosity |

For the complete configuration reference (including timeouts, EMA tuning, pool limits, and health-check log filtering), see [docs/configuration.md](docs/configuration.md).

---

## Deployment Options

Ready-to-use deployment templates live in [`deploy/`](deploy/):

- **systemd service:** [`deploy/systemd/llama-gate.service`](deploy/systemd/llama-gate.service) & [`deploy/systemd/llama-gate.env.example`](deploy/systemd/llama-gate.env.example)
- **HAProxy failover frontend:** [`deploy/haproxy/haproxy.cfg`](deploy/haproxy/haproxy.cfg)
- **Docker / Compose:** [`deploy/docker/Dockerfile`](deploy/docker/Dockerfile) & [`deploy/docker/docker-compose.yml`](deploy/docker/docker-compose.yml)
- **LiteLLM `429` retry policy:** [`deploy/litellm/litellm-router-snippet.yaml`](deploy/litellm/litellm-router-snippet.yaml)

See [docs/deployment.md](docs/deployment.md) and [docs/metrics.md](docs/metrics.md) for setup guides and Prometheus alert examples.

---

## Comparison with Alternatives

| Tool / Pattern | Concurrency Model | Strengths | Trade-offs |
| :--- | :--- | :--- | :--- |
| **`llama-gate`** | Token-budget dynamic (`N`-way small / `1`-way deep) | Isolates heavy prompts automatically; zero lock leaks; `Retry-After` backpressure; drop-in OpenAI/Anthropic proxy | Single upstream `llama-server` per instance |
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

Core admission, token estimation, and config modules (`gate.py`, `tokens.py`, `config.py`, `metrics.py`) have zero web-framework dependencies and can also be tested with the Python standard library alone (including spec-to-code drift checks and multi-seed stateful property fuzzing):

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_gate.py" -v
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_tokens.py" -v
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_cli_and_config.py" -v
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_spec_conformance.py" -v
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_stateful_properties.py" -v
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
