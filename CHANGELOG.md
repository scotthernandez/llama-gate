# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.1] - 2026-12-07

### Added
- Diagnostic response headers on `HTTP 429` admission rejections: `X-Llama-Gate-Reason`, `X-Llama-Gate-Queue-Depth`, and `X-Llama-Gate-Priority-Applied`, so upstream schedulers (e.g. LiteLLM) can correlate shed events with gate logs without parsing response bodies.

## [0.1.0] - 2026-12-01

### Added
- Packaged `llama-gate` as an installable Python `>=3.10` package (`src/llama_gate/`) with a `llama-gate` CLI entrypoint.
- Token-budget `DynamicAdmissionGate` isolating deep prompts (`>= deep_threshold`) for solitary exclusive execution while allowing concurrent small requests up to `max_parallel_small`.
- FIFO queue anti-starvation so waiting deep requests cannot be starved by continuous small-request traffic.
- Automatic upstream `/slots` discovery (`n_ctx` and slot count) and periodic ground-truth reconciliation loop with monotonic clock watchdog TTL lease reclamation.
- FastAPI reverse proxy supporting configurable gated paths (defaulting to `/v1/chat/completions`, `/v1/completions`, `/completion`, `/v1/messages`, and `/v1/responses`) with SSE streaming passthrough, client disconnect abort handling, upstream error status propagation, and `HTTP 429` backpressure with configurable EMA-based `Retry-After`.
- `/health`, `/slots`, and merged `/metrics` Prometheus exposition endpoints, plus quiet health-check logging (`httpx`/`httpcore` at `WARNING`, `uvicorn.access` `/health 200` filter, and transition-only `/health` logs).
- Startup, topology-change, and daily periodic auditing comparing explicit `max_parallel_small` / `deep_threshold` overrides against upstream `/slots` discovered values (surfaced in logs and `/health`).
- Normative behavioral specification ([`docs/SPEC.md`](docs/SPEC.md)), automated doc/config/metric drift conformance tests (`tests/test_spec_conformance.py`), executable invariants (`check_invariants()`), stateful property/fuzz tests (`tests/test_stateful_properties.py`), and a formal [Quint specification](spec/admission_gate.qnt) wired into CI.
- Sanitized deployment configurations for systemd, HAProxy, Docker / Docker Compose, and LiteLLM Router, plus full architecture and operations documentation.
