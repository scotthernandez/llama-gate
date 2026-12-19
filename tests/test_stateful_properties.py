"""Stdlib-only stateful property tests for BasaltAdmissionGate.

Mirrors the safety invariants checked by spec/admission_gate.qnt directly
against the Python implementation in src/llama_gate/gate.py, plus targeted
regression tests for fast-lane background caps, idle background guards, and
strict per-lane FIFO ordering (no queue jumping).
"""

from __future__ import annotations

import asyncio
import random
import unittest

from llama_gate.config import GateConfig
from llama_gate.gate import BasaltAdmissionGate


class TestBasaltStatefulProperties(unittest.IsolatedAsyncioTestCase):
    """Randomized state-machine invariant checks mirroring spec/admission_gate.qnt."""

    def _make_gate(self, **overrides) -> BasaltAdmissionGate:
        defaults = dict(
            token_budget=160,
            min_concurrency=1,
            max_concurrency=4,
            itl_ceiling_s=0.035,
            fast_lane_enabled=True,
            fast_lane_max_tokens=8,
            fast_lane_max_concurrency=2,
            max_background=1,
            queue_timeout=5.0,
            background_queue_timeout=5.0,
            watchdog_ttl=5.0,
        )
        defaults.update(overrides)
        return BasaltAdmissionGate(GateConfig(**defaults))

    def _assert_invariants(self, gate: BasaltAdmissionGate) -> None:
        cfg = gate.config
        leases = gate.in_flight_leases
        queue = gate.waiting_queue

        # nonNegativeCountersInv
        self.assertGreaterEqual(gate.in_flight_tokens, 0)
        self.assertGreaterEqual(gate._background_in_flight, 0)

        # tokenConservationInv
        self.assertEqual(
            gate.in_flight_tokens,
            sum(lease.estimated_tokens for lease in leases.values()),
        )

        # backgroundConservationInv
        self.assertEqual(
            gate._background_in_flight,
            sum(1 for lease in leases.values() if lease.is_background),
        )

        # strictBackgroundCapInv
        if cfg.max_background is not None:
            self.assertLessEqual(gate._background_in_flight, cfg.max_background)

        # aimdBoundsInv
        self.assertGreaterEqual(gate.current_concurrency, cfg.min_concurrency)
        self.assertLessEqual(gate.current_concurrency, cfg.max_concurrency)

        # fastLaneCapInv
        fast_lane_limit = cfg.fast_lane_max_concurrency or cfg.max_concurrency
        self.assertLessEqual(
            sum(1 for lease in leases.values() if lease.is_fast_lane),
            fast_lane_limit,
        )

        # queueDisjointnessInv
        q_ids = [entry.call_id for entry in queue]
        self.assertEqual(len(q_ids), len(set(q_ids)))
        self.assertFalse(set(q_ids) & set(leases.keys()))

        # session accounting leak check
        gate.check_session_accounting()

        # progressEnabledInv (when completely idle and head eligible under bg caps)
        if not leases and queue:
            head = queue[0]
            bg_blocked = head.is_background and (
                gate._peer_busy
                or (
                    cfg.max_background is not None
                    and gate._background_in_flight >= cfg.max_background
                )
            )
            if not bg_blocked:
                self.assertTrue(gate._can_admit_locked(head))

    async def test_randomized_state_machine_invariants(self) -> None:
        """Exercise random sequences of enqueue/admit/release/cancel/reclaim/AIMD/peer_busy."""
        for seed in (1, 7, 42, 1337, 2026):
            rng = random.Random(seed)
            gate = self._make_gate(queue_timeout=30.0, background_queue_timeout=30.0)
            gate._aimd_cooldown_s = 0.0
            pending: dict[str, asyncio.Task[str]] = {}
            next_id = 1

            for _ in range(120):
                op = rng.choice(
                    [
                        "acquire_fast",
                        "acquire_budget",
                        "release",
                        "cancel_queued",
                        "reclaim",
                        "aimd",
                        "peer_busy",
                    ]
                )
                if op in ("acquire_fast", "acquire_budget") and len(pending) < 6:
                    cid = f"r_{next_id}"
                    next_id += 1
                    tokens = 4 if op == "acquire_fast" else rng.choice([20, 80, 180])
                    is_bg = rng.choice([False, True])
                    task = asyncio.create_task(
                        gate.acquire(
                            cid,
                            tokens,
                            is_background=is_bg,
                            session_id=f"s_{cid}",
                        )
                    )
                    pending[cid] = task
                    await asyncio.sleep(0)
                elif op == "release" and gate.in_flight_leases:
                    cid = rng.choice(list(gate.in_flight_leases.keys()))
                    await gate.release(cid)
                    task = pending.pop(cid, None)
                    if task is not None:
                        await task
                elif op == "cancel_queued" and gate.waiting_queue:
                    cid = rng.choice([q.call_id for q in gate.waiting_queue])
                    task = pending.pop(cid, None)
                    if task is not None and not task.done():
                        task.cancel()
                        try:
                            await task
                        except asyncio.CancelledError:
                            pass
                elif op == "reclaim" and gate.in_flight_leases:
                    cid = rng.choice(list(gate.in_flight_leases.keys()))
                    gate.in_flight_leases[cid].acquired_at -= 10.0
                    await gate._reclaim_stale_leases()
                    task = pending.pop(cid, None)
                    if task is not None and task.done():
                        await task
                elif op == "aimd":
                    itl = rng.choice([0.01, 0.08])
                    gate._update_concurrency(itl)
                elif op == "peer_busy":
                    gate._peer_busy = rng.choice([False, True])

                self._assert_invariants(gate)

            # Clean up remaining tasks and leases
            for task in list(pending.values()):
                if not task.done():
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
            for cid in list(gate.in_flight_leases.keys()):
                await gate.release(cid)
            self._assert_invariants(gate)

    async def test_fast_lane_respects_max_background_and_peer_busy(self) -> None:
        """Fast-lane background requests must honor max_background and peer_busy."""
        gate = self._make_gate(
            fast_lane_enabled=True,
            fast_lane_max_tokens=8_000,
            fast_lane_max_concurrency=4,
            max_background=1,
            background_queue_timeout=0.05,
        )
        # First fast-lane background request is admitted.
        await gate.acquire("bg_1", 100, is_background=True)
        self.assertEqual(gate._background_in_flight, 1)

        # Second fast-lane background request must queue and time out, not bypass max_background.
        with self.assertRaises(asyncio.TimeoutError):
            await gate.acquire("bg_2", 100, is_background=True)
        self.assertEqual(gate._background_in_flight, 1)
        await gate.release("bg_1")

        # When peer is busy, even the first background fast-lane request must not bypass.
        gate._peer_busy = True
        with self.assertRaises(asyncio.TimeoutError):
            await gate.acquire("bg_3", 100, is_background=True)
        self.assertEqual(gate._background_in_flight, 0)

    async def test_idle_bypass_still_honors_background_guards(self) -> None:
        """Idle gate admits solo oversized interactive requests, but blocks peer-busy background."""
        gate = self._make_gate(
            token_budget=160,
            fast_lane_max_tokens=0,
            max_background=2,
            background_queue_timeout=0.05,
        )
        # peer_busy blocks idle background admission.
        gate._peer_busy = True
        with self.assertRaises(asyncio.TimeoutError):
            await gate.acquire("bg_peer_busy", 20, is_background=True)
        self.assertEqual(len(gate.in_flight_leases), 0)

        # Solo oversized interactive request is still admitted via idle bypass.
        gate._peer_busy = False
        await gate.acquire("huge_interactive", 200, is_background=False)
        self.assertEqual(gate.in_flight_tokens, 200)
        await gate.release("huge_interactive")

    async def test_no_queue_jumping_within_interactive_lane(self) -> None:
        """A newly arriving small interactive request must not jump ahead of an older larger one."""
        gate = self._make_gate(
            token_budget=100,
            min_concurrency=2,
            max_concurrency=2,
            fast_lane_max_tokens=0,
            queue_timeout=0.5,
        )
        await gate.acquire("held", 60)
        order: list[str] = []

        async def run_req(cid: str, tokens: int) -> None:
            await gate.acquire(cid, tokens)
            order.append(cid)
            await gate.release(cid)

        # Large request waits for remaining budget (needs 80, only 40 free).
        t_large = asyncio.create_task(run_req("large_older", 80))
        await asyncio.sleep(0.02)
        self.assertEqual([q.call_id for q in gate.waiting_queue], ["large_older"])

        # Smaller request arrives later (fits in 40), but must NOT jump ahead of large_older.
        t_small = asyncio.create_task(run_req("small_newer", 20))
        await asyncio.sleep(0.02)
        self.assertEqual(order, [])

        await gate.release("held")
        await asyncio.gather(t_large, t_small)
        self.assertEqual(order, ["large_older", "small_newer"])


if __name__ == "__main__":
    unittest.main()
