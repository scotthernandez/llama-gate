# Formal Specification (`Quint`)

[`admission_gate.qnt`](admission_gate.qnt) models the state machine of [`BasaltAdmissionGate`](../src/llama_gate/gate.py) (v0.3.0) in [Quint](https://quint-lang.org/), a typed, executable specification language based on TLA+.

> **Maintenance rule:** Whenever `src/llama_gate/gate.py` changes admission, fast-lane, AIMD, priority-lane, timeout, or watchdog semantics, update `admission_gate.qnt` and this README in the same commit/PR (see [`AGENTS.md`](../AGENTS.md)).

---

## Modeled State & Transitions

| Quint Element | Python Equivalent (`src/llama_gate/gate.py`) |
| :--- | :--- |
| `TOKEN_BUDGET` | `config.token_budget` (scaled: 1 unit = 1K tokens) |
| `currentConcurrency` | `BasaltAdmissionGate.current_concurrency` (`[min_concurrency, max_concurrency]`) |
| `inFlightTokens` | `BasaltAdmissionGate.in_flight_tokens` |
| `backgroundInFlight` | `BasaltAdmissionGate._background_in_flight` |
| `peerBusy` | `BasaltAdmissionGate._peer_busy` |
| `waitingQueue` | `BasaltAdmissionGate.waiting_queue` |
| `inFlight` | `BasaltAdmissionGate.in_flight_leases` |
| `fastLaneAcquire(...)` | Fast-lane path in `acquire()` (`fast_lane_enabled`, `fast_lane_max_concurrency`) |
| `canAdmit(idx)` / `admit(idx)` | `_can_admit_locked()` / `_admit_now()` |
| `release(reqId)` | `release()` |
| `cancelQueued(idx)` / `timeoutQueued(idx)` | `acquire()` cancellation / `queue_timeout` cleanup |
| `reclaimStale(reqId)` | `_reclaim_stale_leases()` (`watchdog_ttl`) |
| `aimdUpdate(itlViolation)` | `_update_concurrency()` |
| `setPeerBusy(busy)` | `_peer_probe_loop()` |

---

## Safety Invariants Checked (`safetyInv`)

- **`nonNegativeCountersInv`**: `inFlightTokens >= 0` and `backgroundInFlight >= 0`.
- **`tokenConservationInv`**: `inFlightTokens` equals the exact sum of `estimatedTokens` across `inFlight`.
- **`backgroundConservationInv`**: `backgroundInFlight` equals the exact count of background leases in `inFlight`.
- **`aimdBoundsInv`**: `MIN_CONCURRENCY <= currentConcurrency <= MAX_CONCURRENCY`.
- **`fastLaneCapInv`**: Concurrent fast-lane leases never exceed `FAST_LANE_MAX_CONCURRENCY`.
- **`queueDisjointnessInv`**: Waiting request IDs are unique and disjoint from `inFlight`.
- **`progressEnabledInv`**: Whenever the gate is completely idle and `waitingQueue` is non-empty, the head entry is eligible for immediate admission (no idle deadlock).

### Known Policy Gaps (Diagnostic Invariants)

- **`strictBackgroundCapInv`** (`backgroundInFlight <= MAX_BACKGROUND`): *Expected to fail* under the current `gate.py` fast-lane implementation because `acquire()` bypasses `max_background` when admitting fast-lane requests. Run manually to reproduce the counterexample trace:
  ```bash
  npx --yes @informalsystems/quint run spec/admission_gate.qnt \
    --invariant=strictBackgroundCapInv --max-samples=2000 --max-steps=20
  ```

---

## Running Locally

Requires Node.js (`npx`) or a local `quint` install:

```bash
# 1. Type and effect check
npx --yes @informalsystems/quint typecheck spec/admission_gate.qnt

# 2. Run embedded scenario unit tests
npx --yes @informalsystems/quint test spec/admission_gate.qnt

# 3. Randomized state-space fuzzing against all safety invariants
npx --yes @informalsystems/quint run spec/admission_gate.qnt \
  --invariant=safetyInv --max-samples=2000 --max-steps=40

# Optional (requires Apalache / Java): bounded symbolic model checking
npx --yes @informalsystems/quint verify spec/admission_gate.qnt --invariant=safetyInv
```
