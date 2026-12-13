"""Tests for the 4 BREAKING + 2 WARNING fixes from the Basalt admission review.

Covers:
  1. Deprecated env vars: MAX_BACKGROUND/BACKGROUND_QUEUE_TIMEOUT honored;
     obsolete keys produce ONE consolidated startup warning.
  2. Peer GPU-contention probe: off by default, fail-open, throttles admission.
  3. Metrics compat series: active_slots{mode}, active_background_slots, peer_busy.
  4. /health dual keys: new Basalt keys + legacy-compat keys (additive only).
  5. Fast-lane concurrency ceiling.
  6. Retry-After floor >= 5s.
"""

from __future__ import annotations

import asyncio
import logging
import unittest
from unittest import mock

import httpx

from llama_gate.config import GateConfig
from llama_gate.gate import BasaltAdmissionGate
from llama_gate.metrics import render_gate_metrics
from llama_gate.proxy import _dynamic_retry_after


class TestDeprecatedEnvVars(unittest.TestCase):
    """Fix #1: honored keys + one consolidated warning for obsolete keys."""

    def test_max_background_and_queue_timeout_are_honored(self) -> None:
        """MAX_BACKGROUND / BACKGROUND_QUEUE_TIMEOUT must NOT be flagged deprecated."""
        cfg = GateConfig()
        environ = {
            "LLAMA_GATE_MAX_BACKGROUND": "2",
            "LLAMA_GATE_BACKGROUND_QUEUE_TIMEOUT": "30",
        }
        ignored = cfg.deprecated_keys_explicitly_set(environ)
        self.assertNotIn("LLAMA_GATE_MAX_BACKGROUND", ignored)
        self.assertNotIn("LLAMA_GATE_BACKGROUND_QUEUE_TIMEOUT", ignored)

    def test_from_env_parses_honored_keys(self) -> None:
        cfg = GateConfig.from_env(
            {
                "LLAMA_GATE_MAX_BACKGROUND": "3",
                "LLAMA_GATE_BACKGROUND_QUEUE_TIMEOUT": "45.5",
            }
        )
        self.assertEqual(cfg.max_background, 3)
        self.assertEqual(cfg.background_queue_timeout, 45.5)

    def test_obsolete_keys_produce_single_consolidated_warning(self) -> None:
        """All obsolete keys set -> exactly ONE warning record listing them all.

        Note: PEER_SLOTS_URL is NOT in this list — it is honored again by the
        re-added peer probe (fix #2), so it is no longer deprecated.
        """
        cfg = GateConfig()
        environ = {
            "LLAMA_GATE_DEEP_THRESHOLD": "4096",
            "LLAMA_GATE_RECONCILE_INTERVAL": "5",
            "LLAMA_GATE_OVERRIDE_LOG_INTERVAL": "60",
            "LLAMA_GATE_BACKGROUND_RESERVE_SLOTS": "1",
        }
        with self.assertLogs("llama-gate", level=logging.WARNING) as cm:
            cfg.log_deprecated_keys_warning(environ)
        # Exactly one consolidated warning, not one per key.
        self.assertEqual(len(cm.records), 1)
        msg = cm.records[0].getMessage()
        # Every obsolete key is named, with its replacement.
        for key in environ:
            self.assertIn(key, msg)
        # Replacement keys are surfaced.
        self.assertIn("LLAMA_GATE_TOKEN_BUDGET", msg)
        self.assertIn("LLAMA_GATE_MAX_BACKGROUND", msg)

    def test_no_warning_when_no_deprecated_keys_set(self) -> None:
        cfg = GateConfig()
        logger = logging.getLogger("llama-gate")
        with mock.patch.object(logger, "warning") as warn:
            cfg.log_deprecated_keys_warning({})
        warn.assert_not_called()


class TestMaxBackgroundEnforcement(unittest.IsolatedAsyncioTestCase):
    """Fix #1: background-lane hard cap is enforced."""

    def _gate(self, **overrides) -> BasaltAdmissionGate:
        defaults = dict(
            token_budget=160_000,
            min_concurrency=1,
            max_concurrency=4,
            fast_lane_max_tokens=0,  # disable fast lane so all go through queue
            queue_timeout=20.0,
            watchdog_ttl=300.0,
            max_background=1,
        )
        defaults.update(overrides)
        return BasaltAdmissionGate(GateConfig(**defaults))

    async def test_background_cap_blocks_second_background(self) -> None:
        gate = self._gate(max_background=1)
        await gate.acquire("bg_1", 1000, is_background=True)
        self.assertEqual(gate._background_in_flight, 1)
        # Second background request cannot be admitted (cap=1).
        task = asyncio.create_task(gate.acquire("bg_2", 1000, is_background=True, queue_timeout=0.1))
        await asyncio.sleep(0.05)
        self.assertEqual(gate._background_in_flight, 1)
        self.assertEqual(len(gate.waiting_queue), 1)
        with self.assertRaises(asyncio.TimeoutError):
            await task
        await gate.release("bg_1")

    async def test_background_cap_released_frees_slot(self) -> None:
        gate = self._gate(max_background=1)
        await gate.acquire("bg_1", 1000, is_background=True)
        await gate.release("bg_1")
        self.assertEqual(gate._background_in_flight, 0)
        # Now a new background request is admitted.
        await gate.acquire("bg_2", 1000, is_background=True)
        self.assertEqual(gate._background_in_flight, 1)
        await gate.release("bg_2")


class TestBackgroundQueueTimeout(unittest.IsolatedAsyncioTestCase):
    """Fix #1: BACKGROUND_QUEUE_TIMEOUT is honored for background requests."""

    async def test_background_uses_configured_timeout(self) -> None:
        cfg = GateConfig(
            token_budget=10_000,
            min_concurrency=1,
            max_concurrency=1,
            fast_lane_max_tokens=0,
            queue_timeout=20.0,
            watchdog_ttl=300.0,
            background_queue_timeout=0.1,
        )
        gate = BasaltAdmissionGate(cfg)
        await gate.acquire("req_1", 6000)
        # Background request with no explicit timeout uses background_queue_timeout.
        task = asyncio.create_task(gate.acquire("bg_1", 6000, is_background=True))
        with self.assertRaises(asyncio.TimeoutError):
            await task
        await gate.release("req_1")


class TestPeerProbe(unittest.IsolatedAsyncioTestCase):
    """Fix #2: peer probe off by default, fail-open, throttles admission."""

    def _gate(self, **overrides) -> BasaltAdmissionGate:
        defaults = dict(
            token_budget=160_000,
            min_concurrency=1,
            max_concurrency=4,
            fast_lane_max_tokens=0,
            queue_timeout=20.0,
            watchdog_ttl=300.0,
        )
        defaults.update(overrides)
        return BasaltAdmissionGate(GateConfig(**defaults))

    async def test_off_by_default_no_probe_task(self) -> None:
        """No peer_slots_url -> no probe task, _peer_busy stays False."""
        gate = self._gate()
        await gate.start()
        try:
            self.assertIsNone(gate._peer_probe_task)
            self.assertFalse(gate._peer_busy)
        finally:
            await gate.stop()

    async def test_probe_task_started_when_url_set(self) -> None:
        gate = self._gate(peer_slots_url="http://peer:1235")
        # Prevent the real loop from running; we just check the task is created.
        gate._peer_probe_loop = mock.AsyncMock()
        await gate.start()
        try:
            self.assertIsNotNone(gate._peer_probe_task)
        finally:
            await gate.stop()

    async def test_fail_open_on_probe_error(self) -> None:
        """Probe error leaves _peer_busy unchanged (fail-open)."""
        gate = self._gate(peer_slots_url="http://peer:1235")
        gate._peer_busy = False

        class _BoomClient:
            def __init__(self, *a, **k):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *a):
                return False

            async def get(self, url):
                raise httpx.ConnectError("peer unreachable")

        with mock.patch("httpx.AsyncClient", _BoomClient):
            gate._running = True
            # Run one iteration by cancelling after first pass.
            task = asyncio.create_task(gate._peer_probe_loop())
            await asyncio.sleep(0.05)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        # Fail-open: still False, admission not blocked.
        self.assertFalse(gate._peer_busy)

    async def test_peer_busy_throttles_admission(self) -> None:
        """When peer busy, effective concurrency halves and background is blocked."""
        gate = self._gate(min_concurrency=4, max_concurrency=4, fast_lane_max_tokens=0)
        gate._peer_busy = True
        # Effective concurrency = max(1, 4 // 2) = 2.
        await gate.acquire("req_1", 1000)
        await gate.acquire("req_2", 1000)
        # Third foreground request must queue (concurrency halved to 2).
        task = asyncio.create_task(gate.acquire("req_3", 1000, queue_timeout=0.1))
        await asyncio.sleep(0.05)
        self.assertEqual(len(gate.waiting_queue), 1)
        with self.assertRaises(asyncio.TimeoutError):
            await task
        # Background is blocked entirely while peer busy.
        bg_task = asyncio.create_task(gate.acquire("bg_1", 1000, is_background=True, queue_timeout=0.1))
        await asyncio.sleep(0.05)
        self.assertEqual(gate._background_in_flight, 0)
        with self.assertRaises(asyncio.TimeoutError):
            await bg_task
        await gate.release("req_1")
        await gate.release("req_2")


class TestMetricsCompatSeries(unittest.TestCase):
    """Fix #3: compatibility metric series restored."""

    def _gate_with_leases(self) -> BasaltAdmissionGate:
        cfg = GateConfig(
            token_budget=160_000,
            min_concurrency=1,
            max_concurrency=4,
            fast_lane_max_tokens=8_000,
            queue_timeout=20.0,
            watchdog_ttl=300.0,
        )
        gate = BasaltAdmissionGate(cfg)
        # Simulate lane membership directly on leases.
        import time

        from llama_gate.gate import Lease

        gate.in_flight_leases["fast_1"] = Lease(
            call_id="fast_1", estimated_tokens=500, acquired_at=time.monotonic(), is_fast_lane=True
        )
        gate.in_flight_leases["deep_1"] = Lease(
            call_id="deep_1", estimated_tokens=50_000, acquired_at=time.monotonic(), is_fast_lane=False
        )
        gate.in_flight_leases["bg_1"] = Lease(
            call_id="bg_1", estimated_tokens=1_000, acquired_at=time.monotonic(),
            is_background=True, is_fast_lane=False,
        )
        gate._background_in_flight = 1
        gate._peer_busy = True
        return gate

    def test_compat_series_present(self) -> None:
        gate = self._gate_with_leases()
        out = render_gate_metrics(gate)
        # mode-labeled series restored
        self.assertIn('llama_gate_active_slots_by_mode{mode="small"} 1', out)
        self.assertIn('llama_gate_active_slots_by_mode{mode="deep"} 2', out)
        # background slots restored
        self.assertIn("llama_gate_active_background_slots 1", out)
        # peer_busy restored
        self.assertIn("llama_gate_peer_busy 1", out)
        # bare active_slots alias still works
        self.assertIn("llama_gate_active_slots 3", out)

    def test_removed_metrics_not_resurrected(self) -> None:
        """Dead-semantics metrics must NOT reappear in the render output."""
        gate = self._gate_with_leases()
        out = render_gate_metrics(gate)
        for dead in (
            "llama_gate_reconciliations_total",
            "llama_gate_deep_threshold_tokens",
            "llama_gate_max_parallel_small",
            "llama_gate_turn_duration_ema_seconds",
        ):
            self.assertNotIn(dead, out)


class TestHealthDualKeys(unittest.IsolatedAsyncioTestCase):
    """Fix #4: /health snapshot emits new Basalt keys AND legacy-compat keys."""

    async def test_snapshot_has_new_and_legacy_keys(self) -> None:
        cfg = GateConfig(
            token_budget=160_000,
            min_concurrency=1,
            max_concurrency=4,
            fast_lane_max_tokens=8_000,
            queue_timeout=20.0,
            watchdog_ttl=300.0,
        )
        gate = BasaltAdmissionGate(cfg)
        import time

        from llama_gate.gate import Lease

        gate.in_flight_leases["fast_1"] = Lease(
            call_id="fast_1", estimated_tokens=500, acquired_at=time.monotonic(), is_fast_lane=True
        )
        gate.in_flight_leases["deep_1"] = Lease(
            call_id="deep_1", estimated_tokens=50_000, acquired_at=time.monotonic(), is_fast_lane=False
        )
        gate._background_in_flight = 0
        snap = gate.snapshot()
        # New Basalt keys present (additive only).
        for key in (
            "in_flight_tokens",
            "token_budget",
            "current_concurrency",
            "waiting_queue_depth",
            "in_flight_leases",
        ):
            self.assertIn(key, snap)
        # Legacy-compat keys present.
        self.assertEqual(snap["active_small"], 1)
        self.assertEqual(snap["active_deep"], 1)
        self.assertEqual(snap["active_background"], 0)
        self.assertFalse(snap["peer_busy"])
        # Removed-with-no-replacement keys are null (not absent).
        for key in ("deep_threshold", "max_parallel_small", "discovered", "overrides"):
            self.assertIn(key, snap)
            self.assertIsNone(snap[key])


class TestFastLaneCeiling(unittest.IsolatedAsyncioTestCase):
    """Fix #5: fast-lane concurrency ceiling prevents burst overwhelm."""

    def _gate(self, **overrides) -> BasaltAdmissionGate:
        defaults = dict(
            token_budget=160_000,
            min_concurrency=1,
            max_concurrency=4,
            fast_lane_max_tokens=8_000,
            fast_lane_max_concurrency=2,
            queue_timeout=20.0,
            watchdog_ttl=300.0,
        )
        defaults.update(overrides)
        return BasaltAdmissionGate(GateConfig(**defaults))

    async def test_fast_lane_ceiling_enforced(self) -> None:
        gate = self._gate(fast_lane_max_concurrency=2)
        await gate.acquire("fast_1", 500)
        await gate.acquire("fast_2", 500)
        # Third fast request exceeds ceiling -> must queue, not bypass.
        task = asyncio.create_task(gate.acquire("fast_3", 500, queue_timeout=0.1))
        await asyncio.sleep(0.05)
        self.assertEqual(len(gate.waiting_queue), 1)
        with self.assertRaises(asyncio.TimeoutError):
            await task
        await gate.release("fast_1")
        await gate.release("fast_2")

    async def test_fast_lane_ceiling_zero_uses_max_concurrency(self) -> None:
        """fast_lane_max_concurrency=0 resolves to max_concurrency."""
        gate = self._gate(fast_lane_max_concurrency=0, max_concurrency=1)
        await gate.acquire("fast_1", 500)
        task = asyncio.create_task(gate.acquire("fast_2", 500, queue_timeout=0.1))
        await asyncio.sleep(0.05)
        self.assertEqual(len(gate.waiting_queue), 1)
        with self.assertRaises(asyncio.TimeoutError):
            await task
        await gate.release("fast_1")

    async def test_ceiling_counts_only_fast_lane_leases(self) -> None:
        """Budget-admitted (non-fast) leases must not consume fast-lane ceiling."""
        gate = self._gate(fast_lane_max_concurrency=1, fast_lane_max_tokens=8_000)
        # Admit a large (budget) request directly, bypassing fast lane.
        gate._admit_now("deep_1", 50_000, is_background=False, is_fast_lane=False)
        # A fast request should still be admitted (ceiling=1, fast count=0).
        await gate.acquire("fast_1", 500)
        self.assertEqual(gate.in_flight_leases["fast_1"].is_fast_lane, True)
        await gate.release("deep_1")
        await gate.release("fast_1")


class TestRetryAfterFloor(unittest.TestCase):
    """Fix #6: Retry-After floor >= 5s (old backoff behavior)."""

    def test_floor_is_five_seconds_by_default(self) -> None:
        cfg = GateConfig()
        gate = BasaltAdmissionGate(cfg)
        # Even with zero pressure, floor applies.
        self.assertGreaterEqual(_dynamic_retry_after(gate), 5)

    def test_floor_applies_under_low_pressure(self) -> None:
        cfg = GateConfig(token_budget=160_000)
        gate = BasaltAdmissionGate(cfg)
        gate.in_flight_tokens = 100  # negligible pressure -> raw would be ~1s
        self.assertGreaterEqual(_dynamic_retry_after(gate), 5)

    def test_cap_still_applies(self) -> None:
        cfg = GateConfig(token_budget=100, retry_after_max=10)
        gate = BasaltAdmissionGate(cfg)
        gate.in_flight_tokens = 1_000_000  # huge pressure
        gate.waiting_queue.append(mock.Mock())
        gate.waiting_queue.append(mock.Mock())
        self.assertLessEqual(_dynamic_retry_after(gate), 10)


if __name__ == "__main__":
    unittest.main()