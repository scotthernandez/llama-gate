# Contributing to llama-gate

Thank you for your interest in contributing to `llama-gate`!

## Development Setup

```bash
git clone https://github.com/scotthernandez/llama-gate.git
cd llama-gate
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## Running Tests and Linting

Run the full test suite and linter before submitting a pull request:

```bash
ruff check src tests
pytest -v
```

You can also verify that the core admission controller, token estimator, and config
modules work without web framework dependencies:

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_gate.py" -v
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_tokens.py" -v
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_cli_and_config.py" -v
```

## Design Principles

- **Keep core modules framework-free:** `config.py`, `tokens.py`, `gate.py`, and `metrics.py` must not depend on `fastapi` or `uvicorn`.
- **Leak-proof slot accounting:** Any change to request lifecycle or streaming must guarantee slot release on success, upstream errors, timeouts, and client disconnects.
- **Deterministic tests:** Prefer injecting fake clocks and `httpx.MockTransport` instead of real network calls or wall-clock sleeps.

## Pull Request Process

1. Create a focused branch for your change.
2. Add or update unit/integration tests covering the new behavior or bug fix.
3. If you changed admission, fast-lane, AIMD, priority-lane, timeout, or watchdog logic in `src/llama_gate/gate.py`, update `spec/admission_gate.qnt` and `spec/README.md` and run `quint typecheck`, `quint test`, and `quint run --invariant=safetyInv`.
4. Update documentation in `README.md` or `docs/` if configuration, metrics, or CLI flags changed.
5. Ensure `ruff check src tests` and `pytest -v` pass cleanly.
