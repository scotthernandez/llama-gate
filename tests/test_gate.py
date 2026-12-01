"""Unit tests for DynamicAdmissionGate state machine, discovery, and reconciliation."""

from __future__ import annotations

import asyncio
import unittest

from llama_gate.gate import DynamicAdmissionGate


class FakeClock:
    def __init__(self, initial: float = 100.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += seconds
        return self.now


class MockResponse:
    def __init__(self, status_code: int, json_data: object) -> None:
        self.status_code = status_code
        self._json_data = json_data

    def json(self) -> object:
        return self._json_data


class MockSlotsClient:
    def __init__(self, slots_data: object = None, status_code: int = 200) -> None:
        self.slots_data = [] if slots_data is None else slots_data
        self.status_code = status_code

    async def get(self, url: str, *, timeout: float | None = None) -> MockResponse:
        del timeout
        if url == "/slots":
            return MockResponse(self.status_code, self.slots_data)
        return MockResponse(404, {})


class TestDynamicAdmissionGate(unittest.IsolatedAsyncioTestCase):
    async def test_dynamic_discovery(self) -> None:
        gate = DynamicAdmissionGate()
        mock_slots = [
            {"id": 0, "n_ctx": 131072, "is_processing": False},
            {"id": 1, "n_ctx": 131072, "is_processing": False},
        ]
        discovered = await gate.discover_upstream(MockSlotsClient(mock_slots))

        self.assertTrue(discovered)
        self.assertEqual(gate.max_parallel_small, 2)
        self.assertEqual(gate.deep_threshold, 49807)

    async def test_explicit_thresholds_preserved_on_discovery(self) -> None:
        gate = DynamicAdmissionGate(
            deep_threshold=70_000,
            max_parallel_small=3,
            deep_threshold_explicit=True,
            max_small_explicit=True,
        )
        mock_slots = [
            {"id": i, "n_ctx": 131072, "is_processing": False}
            for i in range(4)
        ]
        await gate.discover_upstream(MockSlotsClient(mock_slots))

        self.assertEqual(gate.deep_threshold, 70_000)
        self.assertEqual(gate.max_parallel_small, 3)

    async def test_discovery_wakes_queued_waiters_when_capacity_grows(self) -> None:
        gate = DynamicAdmissionGate(deep_threshold=50_000, max_parallel_small=1)
        await gate.acquire("small_1", tokens=500)

        small_2_acquired = False

        async def run_small_2() -> None:
            nonlocal small_2_acquired
            await gate.acquire("small_2", tokens=500, timeout=2.0)
            small_2_acquired = True

        task = asyncio.create_task(run_small_2())
        await asyncio.sleep(0.03)
        self.assertFalse(small_2_acquired)

        mock_slots = [
            {"id": 0, "n_ctx": 131072, "is_processing": True},
            {"id": 1, "n_ctx": 131072, "is_processing": False},
        ]
        await gate.discover_upstream(MockSlotsClient(mock_slots))
        await asyncio.sleep(0.03)

        self.assertTrue(small_2_acquired)
        self.assertEqual(gate.active_small, 2)

        await gate.release("small_1")
        await gate.release("small_2")
        await task

    async def test_small_request_concurrency(self) -> None:
        gate = DynamicAdmissionGate(deep_threshold=50_000, max_parallel_small=2)

        self.assertFalse(await gate.acquire("req_1", tokens=1000))
        self.assertEqual(gate.active_small, 1)

        self.assertFalse(await gate.acquire("req_2", tokens=2000))
        self.assertEqual(gate.active_small, 2)

        acquired_3rd = False

        async def try_acquire_3rd() -> None:
            nonlocal acquired_3rd
            await gate.acquire("req_3", tokens=1500, timeout=2.0)
            acquired_3rd = True

        task3 = asyncio.create_task(try_acquire_3rd())
        await asyncio.sleep(0.03)
        self.assertFalse(acquired_3rd)
        self.assertEqual(len(gate.waiting_queue), 1)

        await gate.release("req_1")
        await asyncio.sleep(0.03)
        self.assertTrue(acquired_3rd)
        self.assertEqual(gate.active_small, 2)

        await gate.release("req_2")
        await gate.release("req_3")
        self.assertEqual(gate.active_small, 0)
        await task3

    async def test_deep_request_solitary_isolation(self) -> None:
        gate = DynamicAdmissionGate(deep_threshold=50_000, max_parallel_small=2)
        await gate.acquire("small_1", tokens=1000)

        deep_acquired = False

        async def run_deep() -> None:
            nonlocal deep_acquired
            is_deep = await gate.acquire("deep_1", tokens=70_000, timeout=2.0)
            self.assertTrue(is_deep)
            deep_acquired = True

        task_deep = asyncio.create_task(run_deep())
        await asyncio.sleep(0.03)
        self.assertFalse(deep_acquired)

        await gate.release("small_1")
        await asyncio.sleep(0.03)
        self.assertTrue(deep_acquired)
        self.assertEqual(gate.active_deep, 1)
        self.assertEqual(gate.active_small, 0)

        small_2_acquired = False

        async def run_small_2() -> None:
            nonlocal small_2_acquired
            await gate.acquire("small_2", tokens=1000, timeout=2.0)
            small_2_acquired = True

        task_small_2 = asyncio.create_task(run_small_2())
        await asyncio.sleep(0.03)
        self.assertFalse(small_2_acquired)

        await gate.release("deep_1")
        await asyncio.sleep(0.03)
        self.assertTrue(small_2_acquired)
        self.assertEqual(gate.active_small, 1)
        self.assertEqual(gate.active_deep, 0)

        await gate.release("small_2")
        await task_deep
        await task_small_2

    async def test_anti_starvation_queue_order(self) -> None:
        gate = DynamicAdmissionGate(deep_threshold=50_000, max_parallel_small=2)
        await gate.acquire("small_1", tokens=1000)

        deep_started = False

        async def run_deep() -> None:
            nonlocal deep_started
            await gate.acquire("deep_1", tokens=60_000, timeout=2.0)
            deep_started = True

        task_deep = asyncio.create_task(run_deep())
        await asyncio.sleep(0.03)

        small_2_started = False

        async def run_small_2() -> None:
            nonlocal small_2_started
            await gate.acquire("small_2", tokens=1000, timeout=2.0)
            small_2_started = True

        task_small_2 = asyncio.create_task(run_small_2())
        await asyncio.sleep(0.03)

        self.assertFalse(small_2_started)
        self.assertFalse(deep_started)

        await gate.release("small_1")
        await asyncio.sleep(0.03)
        self.assertTrue(deep_started)
        self.assertFalse(small_2_started)

        await gate.release("deep_1")
        await asyncio.sleep(0.03)
        self.assertTrue(small_2_started)

        await gate.release("small_2")
        await task_deep
        await task_small_2

    async def test_queue_timeout_cleans_queue_and_wakes_next(self) -> None:
        gate = DynamicAdmissionGate(deep_threshold=50_000, max_parallel_small=2)
        await gate.acquire("small_1", tokens=1000)

        with self.assertRaises(asyncio.TimeoutError):
            await gate.acquire("deep_timeout", tokens=60_000, timeout=0.05)

        self.assertEqual(gate.metrics_timeouts_total, 1)
        self.assertEqual(gate.waiting_queue, [])

        self.assertFalse(await gate.acquire("small_2", tokens=1000, timeout=0.2))
        await gate.release("small_1")
        await gate.release("small_2")

    async def test_cancellation_while_queued_unblocks_behind(self) -> None:
        gate = DynamicAdmissionGate(deep_threshold=50_000, max_parallel_small=2)
        await gate.acquire("small_1", tokens=1000)

        task_deep = asyncio.create_task(gate.acquire("deep_1", tokens=60_000, timeout=2.0))
        await asyncio.sleep(0.03)

        small_2_acquired = False

        async def run_small_2() -> None:
            nonlocal small_2_acquired
            await gate.acquire("small_2", tokens=500, timeout=2.0)
            small_2_acquired = True

        task_small_2 = asyncio.create_task(run_small_2())
        await asyncio.sleep(0.03)
        self.assertFalse(small_2_acquired)

        task_deep.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task_deep

        await asyncio.sleep(0.03)
        self.assertTrue(small_2_acquired)
        self.assertEqual(gate.active_small, 2)

        await gate.release("small_1")
        await gate.release("small_2")
        await task_small_2

    async def test_idempotent_release_and_duplicate_call_id_guard(self) -> None:
        gate = DynamicAdmissionGate(deep_threshold=50_000, max_parallel_small=2)
        await gate.acquire("req_1", tokens=100)

        with self.assertRaises(ValueError):
            await gate.acquire("req_1", tokens=100)

        self.assertTrue(await gate.release("req_1"))
        self.assertFalse(await gate.release("req_1"))
        self.assertEqual(gate.active_small, 0)

    async def test_watchdog_reclaim_stale_leases(self) -> None:
        clock = FakeClock(initial=1000.0)
        gate = DynamicAdmissionGate(watchdog_ttl=30.0, clock=clock)

        await gate.acquire("abandoned_req", tokens=1000)
        self.assertEqual(gate.active_small, 1)

        clock.advance(31.0)
        reclaimed = gate.reclaim_stale_leases()
        self.assertEqual(reclaimed, 1)
        self.assertEqual(gate.active_small, 0)
        self.assertEqual(gate.metrics_reclaimed_total, 1)

        # Post-reclaim release is a safe no-op
        self.assertFalse(await gate.release("abandoned_req"))
        self.assertEqual(gate.active_small, 0)

    async def test_physical_slots_reconciliation(self) -> None:
        gate = DynamicAdmissionGate()
        gate.active_small = 2

        idle_slots = [
            {"id": 0, "is_processing": False},
            {"id": 1, "is_processing": False},
        ]
        reconciled = await gate.reconcile_active_slots(MockSlotsClient(idle_slots))

        self.assertTrue(reconciled)
        self.assertEqual(gate.active_small, 0)
        self.assertEqual(gate.active_deep, 0)
        self.assertEqual(gate.metrics_reconciliations_total, 1)

    async def test_reconciliation_preserves_tracked_in_flight_leases(self) -> None:
        gate = DynamicAdmissionGate()
        await gate.acquire("active_req", tokens=500)

        idle_slots = [
            {"id": 0, "is_processing": False},
            {"id": 1, "is_processing": False},
        ]
        reconciled = await gate.reconcile_active_slots(MockSlotsClient(idle_slots))

        self.assertFalse(reconciled)
        self.assertEqual(gate.active_small, 1)
        self.assertEqual(gate.metrics_reconciliations_total, 0)
        await gate.release("active_req")

    async def test_ema_and_dynamic_retry_after_with_fake_clock(self) -> None:
        clock = FakeClock(initial=500.0)
        gate = DynamicAdmissionGate(
            max_parallel_small=2,
            retry_after_min=5.0,
            retry_after_max=60.0,
            clock=clock,
        )

        # Idle fallback returns retry_after_min
        self.assertEqual(gate.calculate_dynamic_retry_after(), 5.0)

        await gate.acquire("req_1", tokens=100)
        clock.advance(20.0)
        await gate.release("req_1")
        # 0.85 * 10.0 + 0.15 * 20.0 = 11.5
        self.assertAlmostEqual(gate.turn_duration_ema, 11.5, places=6)

        await gate.acquire("req_2", tokens=100)
        await gate.acquire("req_3", tokens=100)
        gate.waiting_queue = [("q1", False, clock()), ("q2", False, clock()), ("q3", False, clock())]
        clock.advance(1.5)
        # rem = max(2.0, 11.5 - 1.5) = 10.0; wait = 10.0 + (3 / 2) * 11.5 = 27.25
        self.assertAlmostEqual(gate.calculate_dynamic_retry_after(), 27.25, places=6)

        # Verify upper clamp at retry_after_max
        gate.turn_duration_ema = 100.0
        self.assertEqual(gate.calculate_dynamic_retry_after(), 60.0)

    async def test_custom_ema_and_min_remaining_tunables(self) -> None:
        clock = FakeClock(initial=100.0)
        gate = DynamicAdmissionGate(
            max_parallel_small=1,
            retry_after_min=1.0,
            retry_after_max=60.0,
            retry_after_min_remaining=4.0,
            ema_seed=20.0,
            ema_alpha=0.5,
            ema_min_duration=2.0,
            clock=clock,
        )
        self.assertEqual(gate.turn_duration_ema, 20.0)

        await gate.acquire("req_short", tokens=100)
        clock.advance(0.1)  # Clamped to ema_min_duration=2.0
        await gate.release("req_short")
        # 0.5 * 20.0 + 0.5 * 2.0 = 11.0
        self.assertAlmostEqual(gate.turn_duration_ema, 11.0, places=6)

        await gate.acquire("req_active", tokens=100)
        clock.advance(10.0)
        # rem = max(retry_after_min_remaining=4.0, 11.0 - 10.0) = 4.0
        self.assertAlmostEqual(gate.calculate_dynamic_retry_after(), 4.0, places=6)
        await gate.release("req_active")

    async def test_discovery_override_audit_startup_daily_and_change(self) -> None:
        clock = FakeClock(initial=10_000.0)
        gate = DynamicAdmissionGate(
            deep_threshold=70_000,
            max_parallel_small=2,
            deep_threshold_explicit=True,
            max_small_explicit=True,
            override_log_interval=86_400.0,
            clock=clock,
        )
        self.assertIsNone(gate.snapshot()["discovered"])
        self.assertEqual(
            gate.snapshot()["overrides"],
            {
                "max_parallel_small": {"configured": 2, "discovered": None, "differs": False},
                "deep_threshold": {"configured": 70_000, "discovered": None, "differs": False},
            },
        )

        slots_4 = [{"id": i, "n_ctx": 131_072, "is_processing": False} for i in range(4)]
        client = MockSlotsClient(slots_4)

        with self.assertLogs("llama-gate", level="INFO") as startup_logs:
            await gate.discover_upstream(client)

        joined_startup = "\n".join(startup_logs.output)
        self.assertIn("WARNING", joined_startup)
        self.assertIn("max_parallel_small=2 (override) differs from upstream /slots discovered value=4", joined_startup)
        self.assertIn("deep_threshold=70000 (override) differs from auto-discovered value=49807", joined_startup)

        snap = gate.snapshot()
        self.assertEqual(snap["discovered"], {"slots": 4, "n_ctx": 131_072, "deep_threshold": 49_807})
        self.assertTrue(snap["overrides"]["max_parallel_small"]["differs"])
        self.assertTrue(snap["overrides"]["deep_threshold"]["differs"])

        # Repeat 15s later: unchanged topology and before 24h -> completely silent at INFO
        clock.advance(15.0)
        with self.assertNoLogs("llama-gate", level="INFO"):
            await gate.discover_upstream(client)

        # Advance past 24h -> periodic daily override audit reminder fires
        clock.advance(86_400.0)
        with self.assertLogs("llama-gate", level="INFO") as daily_logs:
            await gate.discover_upstream(client)
        joined_daily = "\n".join(daily_logs.output)
        self.assertIn("Periodic override audit: max_parallel_small=2", joined_daily)
        self.assertIn("Periodic override audit: deep_threshold=70000", joined_daily)

        # Topology change (4 -> 6 slots) immediately logs updated override mismatch
        client.slots_data = [{"id": i, "n_ctx": 131_072, "is_processing": False} for i in range(6)]
        with self.assertLogs("llama-gate", level="INFO") as change_logs:
            await gate.discover_upstream(client)
        self.assertIn("discovered value=6", "\n".join(change_logs.output))

    async def test_discovery_override_matching_and_disabled_daily_audit(self) -> None:
        clock = FakeClock(initial=20_000.0)
        gate = DynamicAdmissionGate(
            deep_threshold=49_807,
            max_parallel_small=2,
            deep_threshold_explicit=True,
            max_small_explicit=True,
            override_log_interval=0.0,
            clock=clock,
        )
        slots_2 = [{"id": i, "n_ctx": 131_072, "is_processing": False} for i in range(2)]
        client = MockSlotsClient(slots_2)

        with self.assertLogs("llama-gate", level="INFO") as logs:
            await gate.discover_upstream(client)
        joined = "\n".join(logs.output)
        self.assertNotIn("WARNING", joined)
        self.assertIn("matches upstream /slots discovered value=2", joined)
        self.assertIn("matches auto-discovered value=49807", joined)

        # Even after 48 hours, interval=0 disables periodic reminders
        clock.advance(172_800.0)
        with self.assertNoLogs("llama-gate", level="INFO"):
            await gate.discover_upstream(client)


if __name__ == "__main__":
    unittest.main()
