
from __future__ import annotations

import asyncio
import time
import unittest

from llama_gate.config import GateConfig
from llama_gate.gate import BasaltAdmissionGate


class TestBasaltAdmissionGate(unittest.IsolatedAsyncioTestCase):
    def _make_gate(self, **overrides) -> BasaltAdmissionGate:
        defaults = dict(
            token_budget=160_000,
            min_concurrency=1,
            max_concurrency=4,
            itl_ceiling_s=0.035,
            fast_lane_max_tokens=8_000,
            queue_timeout=20.0,
            watchdog_ttl=300.0,
        )
        defaults.update(overrides)
        cfg = GateConfig(**defaults)
        return BasaltAdmissionGate(cfg)

    async def test_fast_lane_bypasses_queue(self) -> None:
        """Requests under fast_lane_max_tokens are admitted immediately without queuing."""
        gate = self._make_gate(fast_lane_max_tokens=1000)
        await gate.acquire("fast_1", 500)
        self.assertEqual(len(gate.in_flight_leases), 1)
        self.assertEqual(gate.in_flight_tokens, 500)
        await gate.release("fast_1")

    async def test_token_budget_queues_when_exceeded(self) -> None:
        """Requests exceeding remaining token budget are queued."""
        gate = self._make_gate(token_budget=10_000, fast_lane_max_tokens=0)
        await gate.acquire("req_1", 6000)
        task = asyncio.create_task(gate.acquire("req_2", 6000, queue_timeout=0.1))
        await asyncio.sleep(0.05)
        self.assertEqual(len(gate.waiting_queue), 1)
        with self.assertRaises(asyncio.TimeoutError):
            await task
        self.assertEqual(len(gate.waiting_queue), 0)
        await gate.release("req_1")

    async def test_concurrency_limit_queues_when_exceeded(self) -> None:
        """Requests exceeding current_concurrency are queued."""
        gate = self._make_gate(min_concurrency=2, max_concurrency=2, fast_lane_max_tokens=0)
        await gate.acquire("req_1", 1000)
        await gate.acquire("req_2", 1000)
        task = asyncio.create_task(gate.acquire("req_3", 1000, queue_timeout=0.1))
        await asyncio.sleep(0.05)
        self.assertEqual(len(gate.waiting_queue), 1)
        with self.assertRaises(asyncio.TimeoutError):
            await task
        await gate.release("req_1")
        await gate.release("req_2")

    async def test_aimd_growth_on_fast_itl(self) -> None:
        """Concurrency grows when ITL samples (via record_token) are below ceiling."""
        gate = self._make_gate(min_concurrency=1, max_concurrency=4, itl_ceiling_s=0.05)
        gate._aimd_cooldown_s = 0.0  # disable rate limiting for deterministic test
        await gate.acquire("req_1", 1000)
        # Four fast tokens -> three ITL samples below ceiling (AIMD needs >= 3)
        for _ in range(4):
            gate.record_token("req_1")
            await asyncio.sleep(0.01)
        self.assertEqual(gate.current_concurrency, 2)
        await gate.release("req_1")

    async def test_aimd_shrink_on_slow_itl(self) -> None:
        """Concurrency shrinks when ITL samples (via record_token) exceed ceiling."""
        gate = self._make_gate(min_concurrency=1, max_concurrency=4, itl_ceiling_s=0.01)
        gate._aimd_cooldown_s = 0.0
        gate.current_concurrency = 3
        await gate.acquire("req_1", 1000)
        # Slow tokens -> ITL samples above ceiling
        for _ in range(4):
            gate.record_token("req_1")
            await asyncio.sleep(0.03)
        self.assertEqual(gate.current_concurrency, 2)
        await gate.release("req_1")

    async def test_aimd_respects_min_max_bounds(self) -> None:
        """Concurrency never exceeds configured bounds."""
        gate = self._make_gate(min_concurrency=2, max_concurrency=3, itl_ceiling_s=0.05)
        gate._aimd_cooldown_s = 0.0
        # Grow: fast ITL should stop at max_concurrency=3
        for _ in range(10):
            await gate.acquire("req", 1000)
            for _ in range(4):
                gate.record_token("req")
                await asyncio.sleep(0.01)
            await gate.release("req")
        self.assertEqual(gate.current_concurrency, 3)
        # Shrink: slow ITL should stop at min_concurrency=2
        for _ in range(10):
            await gate.acquire("req", 1000)
            for _ in range(4):
                gate.record_token("req")
                await asyncio.sleep(0.08)
            await gate.release("req")
        self.assertEqual(gate.current_concurrency, 2)

    async def test_ttft_does_not_drive_aimd(self) -> None:
        """release(ttft=...) records TTFT but never adjusts AIMD concurrency."""
        gate = self._make_gate(min_concurrency=2, max_concurrency=4, itl_ceiling_s=0.05)
        await gate.acquire("req_1", 1000)
        # A multi-second TTFT would violate the 35ms ceiling under the old logic
        await gate.release("req_1", ttft=5.0)
        self.assertEqual(gate.current_concurrency, 2)  # unchanged

    async def test_interactive_priority_before_background(self) -> None:
        """Interactive requests are admitted before background requests in queue."""
        gate = self._make_gate(min_concurrency=1, max_concurrency=1, fast_lane_max_tokens=0)
        await gate.acquire("held", 1000)
        task_bg = asyncio.create_task(
            gate.acquire("bg_1", 1000, is_background=True, queue_timeout=0.5)
        )
        await asyncio.sleep(0.05)
        task_int = asyncio.create_task(
            gate.acquire("int_1", 1000, is_background=False, queue_timeout=0.5)
        )
        await asyncio.sleep(0.05)
        self.assertEqual(len(gate.waiting_queue), 2)
        await gate.release("held")
        admitted_int = await task_int
        self.assertEqual(admitted_int, "int_1")
        await gate.release("int_1")
        admitted_bg = await task_bg
        self.assertEqual(admitted_bg, "bg_1")
        await gate.release("bg_1")

    async def test_queue_timeout_cleans_queue_and_increments_metrics(self) -> None:
        """Timed-out requests are removed from queue and metrics_timeouts_total incremented."""
        gate = self._make_gate(min_concurrency=1, max_concurrency=1, fast_lane_max_tokens=0)
        await gate.acquire("held", 1000)
        self.assertEqual(gate.metrics_timeouts_total, 0)
        with self.assertRaises(asyncio.TimeoutError):
            await gate.acquire("timeout_req", 1000, queue_timeout=0.05)
        self.assertEqual(gate.metrics_timeouts_total, 1)
        self.assertEqual(len(gate.waiting_queue), 0)
        await gate.release("held")

    async def test_idempotent_release_and_duplicate_call_id_guard(self) -> None:
        """Releasing an unknown call_id is a no-op; release returns None."""
        gate = self._make_gate()
        await gate.acquire("req_1", 1000)
        # release() returns None (no return value), just releases the lease
        await gate.release("req_1")
        # Releasing again is a no-op (lease already gone)
        await gate.release("req_1")
        # After release, the call_id should be reusable
        await gate.acquire("req_1", 1000)
        await gate.release("req_1")

    async def test_watchdog_reclaim_stale_leases(self) -> None:
        """Leases older than watchdog_ttl are reclaimed by watchdog."""
        gate = self._make_gate(watchdog_ttl=0.1)
        await gate.acquire("stale_req", 1000)
        self.assertEqual(len(gate.in_flight_leases), 1)
        await asyncio.sleep(0.15)
        await gate._reclaim_stale_leases()
        self.assertEqual(len(gate.in_flight_leases), 0)
        self.assertEqual(gate.metrics_reclaimed_total, 1)

    async def test_record_token_updates_last_itl_sample(self) -> None:
        """record_token updates last_itl_sample after two tokens (ITL = time between)."""
        gate = self._make_gate(min_concurrency=1, max_concurrency=4, itl_ceiling_s=0.05)
        await gate.acquire("req_1", 1000)
        self.assertIsNone(gate.last_itl_sample)
        # First token: sets last_token_at, no ITL yet
        gate.record_token("req_1")
        await asyncio.sleep(0.02)
        # Second token: computes ITL from first
        gate.record_token("req_1")
        await asyncio.sleep(0.02)
        self.assertIsNotNone(gate.last_itl_sample)
        self.assertLess(gate.last_itl_sample, 0.05)
        await gate.release("req_1")

    async def test_snapshot_returns_current_state(self) -> None:
        """snapshot() returns dict with in_flight_tokens, concurrency, queue depth, etc."""
        gate = self._make_gate()
        await gate.acquire("req_1", 5000)
        snap = gate.snapshot()
        self.assertEqual(snap["in_flight_tokens"], 5000)
        self.assertEqual(snap["in_flight_leases"], 1)
        self.assertEqual(snap["current_concurrency"], gate.current_concurrency)
        self.assertEqual(snap["waiting_queue_depth"], 0)
        await gate.release("req_1")

    async def test_background_request_waits_for_interactive_queue(self) -> None:
        """Background requests do not admit when interactive requests are queued ahead."""
        gate = self._make_gate(min_concurrency=1, max_concurrency=1, fast_lane_max_tokens=0)
        await gate.acquire("held", 1000)
        task_int = asyncio.create_task(gate.acquire("int_1", 1000, queue_timeout=0.3))
        await asyncio.sleep(0.05)
        task_bg = asyncio.create_task(
            gate.acquire("bg_1", 1000, is_background=True, queue_timeout=0.3)
        )
        await asyncio.sleep(0.05)
        await gate.release("held")
        admitted_int = await task_int
        self.assertEqual(admitted_int, "int_1")
        await gate.release("int_1")
        admitted_bg = await task_bg
        self.assertEqual(admitted_bg, "bg_1")
        await gate.release("bg_1")

    async def test_idle_bypass_admits_oversized_solo_request(self) -> None:
        """A request larger than token_budget is admitted when the gate is idle."""
        gate = self._make_gate(token_budget=10_000, min_concurrency=1, fast_lane_max_tokens=0)
        # 15k tokens > 10k budget, but gate is idle -> admitted (no 429 loop)
        call_id = await gate.acquire("big_1", 15_000, queue_timeout=0.1)
        self.assertEqual(call_id, "big_1")
        self.assertEqual(len(gate.waiting_queue), 0)
        self.assertEqual(gate.in_flight_tokens, 15_000)
        await gate.release("big_1")

    async def test_cancelled_queued_request_is_removed_from_queue(self) -> None:
        """Client disconnect (CancelledError) must not leave a ghost queue entry."""
        gate = self._make_gate(min_concurrency=1, max_concurrency=1, fast_lane_max_tokens=0)
        await gate.acquire("held", 1000)
        task = asyncio.create_task(gate.acquire("ghost", 1000, queue_timeout=10.0))
        await asyncio.sleep(0.05)
        self.assertEqual(len(gate.waiting_queue), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(len(gate.waiting_queue), 0)
        # Release the held lease; a fresh background request must now admit
        # (proving the ghost entry did not block the background lane).
        await gate.release("held")
        bg = await gate.acquire("bg_1", 1000, is_background=True, queue_timeout=0.5)
        self.assertEqual(bg, "bg_1")
        await gate.release("bg_1")

    async def test_queue_timeout_zero_fails_fast(self) -> None:
        """queue_timeout=0.0 is honored (fail-fast), not overwritten by default."""
        gate = self._make_gate(min_concurrency=1, max_concurrency=1, fast_lane_max_tokens=0)
        await gate.acquire("held", 1000)
        with self.assertRaises(asyncio.TimeoutError):
            await gate.acquire("fast_fail", 1000, queue_timeout=0.0)
        self.assertEqual(len(gate.waiting_queue), 0)
        self.assertEqual(gate.metrics_timeouts_total, 1)
        await gate.release("held")

    async def test_fast_lane_counts_requests_total(self) -> None:
        """Fast-lane admissions are counted in metrics_requests_total."""
        gate = self._make_gate(fast_lane_max_tokens=1000)
        await gate.acquire("fast_1", 500)
        self.assertEqual(gate.metrics_requests_total, 1)
        await gate.release("fast_1")

    def test_metrics_emit_active_slots_alias(self) -> None:
        """/metrics emits llama_gate_active_slots as a compatibility alias."""
        from llama_gate.metrics import render_gate_metrics

        gate = self._make_gate()
        out = render_gate_metrics(gate)
        self.assertIn("llama_gate_active_slots", out)
        self.assertIn("llama_gate_in_flight_leases", out)


if __name__ == "__main__":
    unittest.main()
