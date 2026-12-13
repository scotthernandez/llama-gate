
from __future__ import annotations

import asyncio
import time
import unittest
from dataclasses import replace

from llama_gate.config import GateConfig
from llama_gate.gate import BasaltAdmissionGate, Lease, detect_thinking_request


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


    async def test_parallel_requests_over_budget_admit_exactly_and_release_clean(self) -> None:
        """N parallel requests whose combined estimate exceeds token_budget:
        exactly the ones that fit are admitted, the rest time out, and the
        in-flight counters increment/decrement exactly (no leaks after
        completion, cancellation, or upstream error)."""
        gate = self._make_gate(
            min_concurrency=8, max_concurrency=8, token_budget=160_000,
            queue_timeout=0.2,
        )
        await gate.acquire("holder", 100_000, session_id="sess-holder")
        self.assertEqual(gate.in_flight_tokens, 100_000)

        async def try_acquire(idx: int) -> bool:
            try:
                await gate.acquire(f"req-{idx}", 20_000, session_id=f"sess-{idx}")
                return True
            except asyncio.TimeoutError:
                return False

        results = await asyncio.gather(*(try_acquire(i) for i in range(8)))
        # 100_000 + 3 * 20_000 == 160_000 exactly; a 4th would overflow.
        self.assertEqual(sum(results), 3)
        self.assertEqual(gate.in_flight_tokens, 160_000)
        self.assertEqual(len(gate.in_flight_leases), 4)
        self.assertEqual(len(gate.waiting_queue), 0)
        self.assertEqual(gate.metrics_timeouts_total, 5)

        # Upstream-error path: the proxy releases the lease in a finally
        # block; tokens must return exactly and the freed budget admits a
        # replacement request.
        victim = next(cid for cid in gate.in_flight_leases if cid.startswith("req-"))
        try:
            raise RuntimeError("simulated upstream error")
        except RuntimeError:
            await gate.release(victim)
        self.assertEqual(gate.in_flight_tokens, 140_000)
        await gate.acquire("replacement", 20_000, session_id="sess-replacement")
        self.assertEqual(gate.in_flight_tokens, 160_000)

        # Full release: every counter back to zero, no session records left.
        for cid in list(gate.in_flight_leases):
            await gate.release(cid)
        self.assertEqual(gate.in_flight_tokens, 0)
        self.assertEqual(len(gate.in_flight_leases), 0)
        self.assertEqual(len(gate.waiting_queue), 0)
        gate.check_session_accounting()
        self.assertEqual(len(gate.session_by_call), 0)

    async def test_aimd_converges_to_min_one_and_grows_back_to_max_four(self) -> None:
        """Spec bounds: ITL above itl_ceiling_s=0.035 shrinks the limit toward
        min_concurrency=1; healthy ITL grows it back to max_concurrency=4 and
        never exceeds it."""
        gate = self._make_gate(min_concurrency=1, max_concurrency=4, itl_ceiling_s=0.035)
        gate._aimd_cooldown_s = 0.0
        gate.current_concurrency = 4
        await gate.acquire("aimd", 1000)

        # Slow phase: each adjustment shrinks; the floor is min_concurrency.
        for _ in range(12):
            gate.record_token("aimd")
            await asyncio.sleep(0.05)
            self.assertGreaterEqual(gate.current_concurrency, 1)
        self.assertEqual(gate.current_concurrency, 1)

        # Fast phase: each adjustment grows; the ceiling is max_concurrency.
        for _ in range(12):
            gate.record_token("aimd")
            await asyncio.sleep(0.002)
            self.assertLessEqual(gate.current_concurrency, 4)
        self.assertEqual(gate.current_concurrency, 4)
        await gate.release("aimd")


class TestFastLane(unittest.IsolatedAsyncioTestCase):
    """Fast lane (task t_63668bab): small non-thinking requests bypass
    the token budget and AIMD concurrency machinery."""

    def _saturated_gate(self, **overrides) -> BasaltAdmissionGate:
        """Gate whose token budget and concurrency slot are fully consumed
        by a held lease, so only fast-lane (or idle-bypass-free) admission
        can get through."""
        config = replace(
            GateConfig(
                token_budget=10_000,
                min_concurrency=1,
                max_concurrency=1,
                queue_timeout=0.2,
            ),
            **overrides,
        )
        gate = BasaltAdmissionGate(config)
        gate.in_flight_tokens = 9_000
        gate.in_flight_leases["holder"] = Lease(
            call_id="holder", estimated_tokens=9_000, acquired_at=time.monotonic()
        )
        return gate

    async def test_2k_non_thinking_admitted_under_saturation(self):
        """Acceptance: a 2K-token non-thinking request is admitted without
        waiting on the budget, even with budget and concurrency exhausted."""
        gate = self._saturated_gate()
        call_id = await asyncio.wait_for(
            gate.acquire("call-fast", 2_000, is_thinking=False),
            timeout=5.0,
        )
        self.assertEqual(call_id, "call-fast")
        self.assertIn("call-fast", gate.in_flight_leases)
        self.assertEqual(gate.metrics_fast_lane_total, 1)
        self.assertEqual(gate.metrics_requests_total, 1)
        self.assertEqual(gate.metrics_timeouts_total, 0)
        await gate.release("call-fast")
        await gate.release("holder")

    async def test_2k_thinking_request_not_fast_laned(self):
        """Acceptance: a 2K-token thinking request is NOT admitted under
        saturation — it queues and times out like any queued request."""
        gate = self._saturated_gate()
        with self.assertRaises(asyncio.TimeoutError):
            await gate.acquire("call-think", 2_000, is_thinking=True)
        self.assertEqual(gate.metrics_fast_lane_total, 0)
        self.assertEqual(gate.metrics_requests_total, 1)
        self.assertEqual(gate.metrics_timeouts_total, 1)
        await gate.release("holder")

    async def test_8k_request_not_fast_laned(self):
        """Acceptance: an 8K+ request is NOT fast-laned (threshold is strict
        inequality: 8000 is not < 8000)."""
        gate = self._saturated_gate()
        with self.assertRaises(asyncio.TimeoutError):
            await gate.acquire("call-big", 8_000, is_thinking=False)
        self.assertEqual(gate.metrics_fast_lane_total, 0)
        await gate.release("holder")

    async def test_max_tokens_counts_toward_size_estimate(self):
        """Size estimate = prompt tokens + requested completion budget:
        a 2K prompt with a 7K max_tokens is 9K >= threshold, so no fast lane."""
        gate = self._saturated_gate()
        with self.assertRaises(asyncio.TimeoutError):
            await gate.acquire("call-big2", 2_000, is_thinking=False, max_tokens=7_000)
        self.assertEqual(gate.metrics_fast_lane_total, 0)
        await gate.release("holder")

    async def test_toggle_disabled(self):
        """Acceptance: fast_lane_enabled=False routes everything through the
        queue/budget machinery (Phase 4 kill switch)."""
        gate = self._saturated_gate(fast_lane_enabled=False)
        with self.assertRaises(asyncio.TimeoutError):
            await gate.acquire("call-off", 2_000, is_thinking=False)
        self.assertEqual(gate.metrics_fast_lane_total, 0)
        self.assertEqual(gate.metrics_timeouts_total, 1)
        await gate.release("holder")

    async def test_fast_lane_counted_in_metrics_and_snapshot(self):
        """Fast-lane admissions increment requests_total AND the dedicated
        fast-lane counter, and surface in the snapshot."""
        gate = self._saturated_gate()
        await gate.acquire("call-m", 2_000, is_thinking=False, session_id="sess-m")
        snap = gate.snapshot()
        self.assertEqual(snap["metrics_requests_total"], 1)
        self.assertEqual(snap["metrics_fast_lane_total"], 1)
        # Session accounting intact on the fast lane
        self.assertEqual(gate.session_by_call.get("call-m"), "sess-m")
        await gate.release("call-m")
        await gate.release("holder")


class TestDetectThinkingRequest(unittest.TestCase):
    """Unit tests for the documented thinking/reasoning detection rule."""

    def test_absent_flags_not_thinking(self):
        self.assertFalse(detect_thinking_request({"messages": []}))
        self.assertFalse(detect_thinking_request({}))

    def test_non_mapping_not_thinking(self):
        self.assertFalse(detect_thinking_request(None))
        self.assertFalse(detect_thinking_request("chat"))
        self.assertFalse(detect_thinking_request(["messages"]))

    def test_chat_template_kwargs_enable_thinking(self):
        self.assertTrue(
            detect_thinking_request({"chat_template_kwargs": {"enable_thinking": True}})
        )
        self.assertFalse(
            detect_thinking_request({"chat_template_kwargs": {"enable_thinking": False}})
        )
        self.assertTrue(
            detect_thinking_request({"chat_template_kwargs": {"enable_thinking": "true"}})
        )

    def test_chat_template_kwargs_thinking_and_reasoning(self):
        self.assertTrue(
            detect_thinking_request({"chat_template_kwargs": {"thinking": True}})
        )
        self.assertTrue(
            detect_thinking_request({"chat_template_kwargs": {"reasoning": "on"}})
        )
        self.assertFalse(
            detect_thinking_request({"chat_template_kwargs": {"thinking": False}})
        )

    def test_reasoning_effort(self):
        self.assertTrue(detect_thinking_request({"reasoning_effort": "high"}))
        self.assertTrue(detect_thinking_request({"reasoning_effort": "medium"}))
        self.assertFalse(detect_thinking_request({"reasoning_effort": "none"}))
        self.assertFalse(detect_thinking_request({"reasoning_effort": "OFF"}))
        self.assertFalse(detect_thinking_request({"reasoning_effort": "disabled"}))
        self.assertFalse(detect_thinking_request({"reasoning_effort": "false"}))

    def test_chat_template_kwargs_reasoning_effort(self):
        self.assertTrue(
            detect_thinking_request({"chat_template_kwargs": {"reasoning_effort": "low"}})
        )
        self.assertFalse(
            detect_thinking_request({"chat_template_kwargs": {"reasoning_effort": "none"}})
        )

    def test_top_level_reasoning_dict(self):
        self.assertTrue(detect_thinking_request({"reasoning": {"enabled": True}}))
        self.assertFalse(detect_thinking_request({"reasoning": {"enabled": False}}))
        self.assertTrue(detect_thinking_request({"reasoning": {"effort": "high"}}))
        self.assertFalse(detect_thinking_request({"reasoning": {"effort": "off"}}))
        self.assertTrue(detect_thinking_request({"thinking": {"enabled": True}}))

    def test_top_level_string_values(self):
        self.assertTrue(detect_thinking_request({"reasoning": "auto"}))
        self.assertTrue(detect_thinking_request({"thinking": "enabled"}))
        self.assertFalse(detect_thinking_request({"thinking": ""}))
        self.assertFalse(detect_thinking_request({"reasoning": "  "}))


if __name__ == "__main__":
    unittest.main()
