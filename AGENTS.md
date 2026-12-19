# Agent Directives — `llama-gate`

This repository implements a token-budget admission controller and reverse proxy for `llama-server` (`BasaltAdmissionGate` in `src/llama_gate/gate.py`).

## Mandatory Formal Spec Sync (`spec/`)

- **Keep Quint in sync with `src/llama_gate/gate.py`:** Whenever you modify admission rules, fast-lane behavior, AIMD concurrency updates, priority/background lane caps, `peer_busy` throttling, queue timeout/cancellation, or watchdog lease reclamation in `src/llama_gate/gate.py`, you **MUST** update [`spec/admission_gate.qnt`](spec/admission_gate.qnt) and [`spec/README.md`](spec/README.md) in the **same commit/PR**.
- **Do not treat a green CI `quint-spec` job as proof of code sync:** CI validates the Quint spec against itself, not against Python source. Review state transitions and invariants side-by-side with `gate.py`.
- **Document intentional policy bypasses as diagnostic invariants:** If an invariant is intentionally violated (e.g., `strictBackgroundCapInv` under the fast-lane bypass), keep it clearly named and documented in `spec/README.md` rather than silently weakening `safetyInv`.

## Verification Commands

Run before finishing any change:

```bash
ruff check src tests
pytest -v
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_gate.py" -v
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_tokens.py" -v
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_cli_and_config.py" -v
```

When `src/llama_gate/gate.py` or `spec/` is touched, also run:

```bash
npx --yes @informalsystems/quint typecheck spec/admission_gate.qnt
npx --yes @informalsystems/quint test spec/admission_gate.qnt
npx --yes @informalsystems/quint run spec/admission_gate.qnt \
  --invariant=safetyInv --max-samples=2000 --max-steps=40
```

## Architecture Guardrails

- Keep core modules (`config.py`, `tokens.py`, `gate.py`, `metrics.py`) free of web framework dependencies (`fastapi`, `uvicorn`).
- Maintain leak-proof lease/session accounting across success, upstream errors, timeouts, cancellations, and watchdog reclamation.
- Prefer deterministic tests (fake clocks / `httpx.MockTransport`) over real sleeps or live network calls.
