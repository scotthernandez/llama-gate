## Summary
Briefly describe the change and the motivation behind it.

## Changes Made
-

## Verification
- [ ] `ruff check src tests` passes
- [ ] `pytest -v` passes
- [ ] Stdlib-only core `unittest` suites (`test_gate.py`, `test_tokens.py`, `test_cli_and_config.py`) pass
- [ ] Quint spec updated and validated (`typecheck`, `test`, `run --invariant=safetyInv`) if `src/llama_gate/gate.py` admission behavior changed
- [ ] Documentation updated (`README.md` / `docs/`) if behavior or flags changed
