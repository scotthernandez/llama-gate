# Formal Specification (`Quint`)

[`admission_gate.qnt`](admission_gate.qnt) models the state machine of [`DynamicAdmissionGate`](../src/llama_gate/gate.py) in [Quint](https://quint-lang.org/), a typed, executable specification language based on TLA+.

---

## Modeled State & Transitions

| Quint Element | Python Equivalent (`src/llama_gate/gate.py`) |
| :--- | :--- |
| `maxParallelSmall` | `DynamicAdmissionGate.max_parallel_small` |
| `activeSmall`, `activeDeep` | `DynamicAdmissionGate.active_small`, `active_deep` |
| `waitingQueue` | `DynamicAdmissionGate.waiting_queue` |
| `inFlight` | `DynamicAdmissionGate.in_flight` |
| `canAdmit(idx)` | `DynamicAdmissionGate._can_admit_locked(idx)` |
| `admit(idx)` / `release(reqId)` | `acquire()` admission / `release()` |
| `cancelQueued(idx)` / `timeoutQueued(idx)` | `acquire()` cancellation / `queue_timeout` cleanup |
| `reclaimStale(reqId)` | `reclaim_stale_leases()` (`watchdog_ttl`) |
| `discoverTopology(newSlots)` | `discover_upstream()` (`/slots` resize) |

---

## Safety Invariants Checked (`safetyInv`)

- **`mutualExclusionInv`** (`LG-ADM-02`): At most one deep request runs at a time, and deep requests never overlap with small requests.
- **`nonNegativeCountersInv`**: `activeSmall >= 0` and `activeDeep >= 0`.
- **`leaseConservationInv`**: `activeSmall` and `activeDeep` match the exact counts in `inFlight`.
- **`queueDisjointnessInv`**: Waiting request IDs are unique and disjoint from `inFlight`.
- **`noStarvationBypassInv`** (`LG-ADM-03`): No small request is admitted while an older deep request sits ahead of it in `waitingQueue`.
- **`progressEnabledInv`**: Whenever all slots are idle and `waitingQueue` is non-empty, the head entry is eligible for immediate admission (no idle deadlock).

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
