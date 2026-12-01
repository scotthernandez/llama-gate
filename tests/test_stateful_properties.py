"""Stateful property-based and randomized schedule tests for DynamicAdmissionGate."""

from __future__ import annotations

import asyncio
import random
import unittest

from llama_gate.gate import DynamicAdmissionGate


class FakeClock:
    def __init__(self, initial: float = 1000.0) -> None:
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
    def __init__(self, slots_data: list[dict[str, object]]) -> None:
        self.slots_data = slots_data

    async def get(self, url: str, *, timeout: float | None = None) -> MockResponse:
        del timeout
        if url == "/slots":
            return MockResponse(200, self.slots_data)
        return MockResponse(404, {})


async def _settle(turns: int = 8) -> None:
    for _ in range(turns):
        await asyncio.sleep(0)


class TestStatefulGateProperties(unittest.IsolatedAsyncioTestCase):
    async def _run_randomized_trace(self, seed: int, steps: int = 80) -> None:
        rng = random.Random(seed)
        clock = FakeClock(initial=5000.0)
        gate = DynamicAdmissionGate(
            deep_threshold=50_000,
            max_parallel_small=2,
            watchdog_ttl=12.0,
            queue_timeout=6.0,
            queue_poll_interval=0.05,
            clock=clock,
        )

        next_seq = 0
        seq_of: dict[str, int] = {}
        tasks: dict[str, asyncio.Task[None]] = {}
        timed_out: set[str] = set()
        cancelled: set[str] = set()

        async def run_request(cid: str, tokens: int, is_deep: bool, enq_seq: int) -> None:
            try:
                admitted_deep = await gate.acquire(cid, tokens, timeout=6.0)
                self.assertEqual(admitted_deep, is_deep)
                if not is_deep:
                    older_deep_waiting = [
                        qcid
                        for qcid, qd, _ in gate.waiting_queue
                        if qd and seq_of[qcid] < enq_seq
                    ]
                    self.assertFalse(
                        older_deep_waiting,
                        f"seed={seed}: small {cid} bypassed older deep {older_deep_waiting}",
                    )
                    self.assertLessEqual(
                        gate.active_small,
                        gate.max_parallel_small,
                        f"seed={seed}: small {cid} admitted above max_parallel_small",
                    )
            except asyncio.TimeoutError:
                timed_out.add(cid)
            except asyncio.CancelledError:
                cancelled.add(cid)

        for _ in range(steps):
            gate.check_invariants()

            queued_ids = [cid for cid, _, _ in gate.waiting_queue]
            active_ids = list(gate.in_flight.keys())

            choices = ["spawn_small", "spawn_deep", "tick", "discover", "reconcile", "reclaim"]
            if active_ids:
                choices.extend(["release", "release", "double_release"])
            if queued_ids:
                choices.append("cancel_queued")

            op = rng.choice(choices)
            if op in {"spawn_small", "spawn_deep"}:
                next_seq += 1
                is_deep = op == "spawn_deep"
                cid = f"req_{seed}_{next_seq}"
                tokens = 60_000 if is_deep else 1_000
                seq_of[cid] = next_seq
                tasks[cid] = asyncio.create_task(run_request(cid, tokens, is_deep, next_seq))
            elif op == "release":
                await gate.release(rng.choice(active_ids))
            elif op == "double_release":
                cid = rng.choice(active_ids)
                self.assertTrue(await gate.release(cid))
                self.assertFalse(await gate.release(cid))
            elif op == "cancel_queued":
                cid = rng.choice(queued_ids)
                tasks[cid].cancel()
            elif op == "tick":
                clock.advance(rng.choice([0.5, 1.5, 4.0, 7.0]))
                async with gate.get_cond():
                    gate.get_cond().notify_all()
            elif op == "reclaim":
                gate.reclaim_stale_leases()
                async with gate.get_cond():
                    gate.get_cond().notify_all()
            elif op == "discover":
                slots = rng.choice([1, 2, 3, 4])
                payload = [
                    {"id": i, "n_ctx": 131_072, "is_processing": i < len(gate.in_flight)}
                    for i in range(slots)
                ]
                await gate.discover_upstream(MockSlotsClient(payload))
            elif op == "reconcile":
                payload = [
                    {"id": i, "n_ctx": 131_072, "is_processing": i < len(gate.in_flight)}
                    for i in range(max(1, gate.max_parallel_small))
                ]
                await gate.reconcile_active_slots(MockSlotsClient(payload))

            await _settle()
            gate.check_invariants()

            # Quiescent progress: idle slots must not leave a waiting queue un-admitted
            if gate.active_deep == 0 and gate.active_small == 0:
                self.assertEqual(
                    gate.waiting_queue,
                    [],
                    f"seed={seed}: gate idle while queue still holds {gate.waiting_queue}",
                )

        # Drain everything cleanly by advancing past timeouts/TTL and releasing remaining slots
        clock.advance(20.0)
        async with gate.get_cond():
            gate.get_cond().notify_all()
        await _settle(12)
        for cid in list(gate.in_flight.keys()):
            await gate.release(cid)
        await _settle(12)
        for task in tasks.values():
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks.values(), return_exceptions=True)

        gate.check_invariants()
        self.assertEqual(gate.active_small, 0)
        self.assertEqual(gate.active_deep, 0)
        self.assertEqual(gate.waiting_queue, [])
        self.assertEqual(gate.in_flight, {})

    async def test_randomized_gate_schedules_preserve_invariants(self) -> None:
        for seed in range(25):
            with self.subTest(seed=seed):
                await self._run_randomized_trace(seed=seed, steps=80)

    async def test_topology_shrink_does_not_preempt_and_blocks_new_small(self) -> None:
        gate = DynamicAdmissionGate(deep_threshold=50_000, max_parallel_small=4)
        await gate.acquire("s1", tokens=100)
        await gate.acquire("s2", tokens=100)
        await gate.acquire("s3", tokens=100)
        self.assertEqual(gate.active_small, 3)

        # Upstream reloads with fewer slots (4 -> 2)
        shrunk_slots = [
            {"id": 0, "n_ctx": 131_072, "is_processing": True},
            {"id": 1, "n_ctx": 131_072, "is_processing": True},
        ]
        await gate.discover_upstream(MockSlotsClient(shrunk_slots))
        self.assertEqual(gate.max_parallel_small, 2)
        self.assertEqual(gate.active_small, 3)  # Existing leases are not preempted
        gate.check_invariants()

        s4_admitted = False

        async def run_s4() -> None:
            nonlocal s4_admitted
            await gate.acquire("s4", tokens=100, timeout=2.0)
            s4_admitted = True

        task4 = asyncio.create_task(run_s4())
        await _settle()
        self.assertFalse(s4_admitted)

        # Releasing one (3 -> 2) still equals max_parallel_small=2, so s4 waits
        await gate.release("s1")
        await _settle()
        self.assertFalse(s4_admitted)
        gate.check_invariants()

        # Releasing a second (2 -> 1) allows s4 to enter slot 2
        await gate.release("s2")
        await _settle()
        self.assertTrue(s4_admitted)
        self.assertEqual(gate.active_small, 2)
        gate.check_invariants()

        await gate.release("s3")
        await gate.release("s4")
        await task4
        gate.check_invariants()


try:
    import hypothesis.strategies as st
    from hypothesis import settings
    from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, rule
except ImportError:
    RuleBasedStateMachine = None  # type: ignore[assignment]


if RuleBasedStateMachine is not None:

    class GateStateMachine(RuleBasedStateMachine):
        def __init__(self) -> None:
            super().__init__()
            self.loop = asyncio.new_event_loop()
            self.clock = FakeClock(initial=100.0)
            self.gate = DynamicAdmissionGate(
                deep_threshold=50_000,
                max_parallel_small=2,
                watchdog_ttl=10.0,
                queue_timeout=5.0,
                queue_poll_interval=0.05,
                clock=self.clock,
            )
            self.seq = 0
            self.tasks: dict[str, asyncio.Task[None]] = {}

        def teardown(self) -> None:
            for task in self.tasks.values():
                if not task.done():
                    task.cancel()
            if self.tasks:
                self.loop.run_until_complete(
                    asyncio.gather(*self.tasks.values(), return_exceptions=True)
                )
            self.loop.close()
            super().teardown()

        def _settle_sync(self) -> None:
            self.loop.run_until_complete(_settle())

        @initialize()
        def setup(self) -> None:
            self.gate.check_invariants()

        @rule(is_deep=st.booleans())
        def enqueue_request(self, is_deep: bool) -> None:
            self.seq += 1
            cid = f"hyp_{self.seq}"
            tokens = 60_000 if is_deep else 500

            async def _spawn() -> asyncio.Task[None]:
                async def _run() -> None:
                    try:
                        await self.gate.acquire(cid, tokens, timeout=5.0)
                    except (asyncio.TimeoutError, asyncio.CancelledError):
                        pass

                return asyncio.create_task(_run())

            self.tasks[cid] = self.loop.run_until_complete(_spawn())
            self._settle_sync()

        @rule(idx_seed=st.integers(min_value=0, max_value=10))
        def release_active(self, idx_seed: int) -> None:
            active = list(self.gate.in_flight.keys())
            if not active:
                return
            cid = active[idx_seed % len(active)]
            self.loop.run_until_complete(self.gate.release(cid))
            self._settle_sync()

        @rule(idx_seed=st.integers(min_value=0, max_value=10))
        def cancel_queued(self, idx_seed: int) -> None:
            if not self.gate.waiting_queue:
                return
            cid, _, _ = self.gate.waiting_queue[idx_seed % len(self.gate.waiting_queue)]
            self.tasks[cid].cancel()
            self._settle_sync()

        @rule(delta=st.floats(min_value=0.5, max_value=12.0, allow_nan=False, allow_infinity=False))
        def advance_clock_and_reclaim(self, delta: float) -> None:
            self.clock.advance(delta)

            async def _wake() -> None:
                async with self.gate.get_cond():
                    self.gate.get_cond().notify_all()

            self.loop.run_until_complete(_wake())
            self.gate.reclaim_stale_leases()
            self._settle_sync()

        @rule(slots=st.integers(min_value=1, max_value=4))
        def discover_slots(self, slots: int) -> None:
            payload = [{"id": i, "n_ctx": 131_072, "is_processing": False} for i in range(slots)]
            self.loop.run_until_complete(self.gate.discover_upstream(MockSlotsClient(payload)))
            self._settle_sync()

        @invariant()
        def invariants_hold(self) -> None:
            self.gate.check_invariants()

    TestHypothesisGateModel = GateStateMachine.TestCase
    TestHypothesisGateModel.settings = settings(max_examples=40, stateful_step_count=30)
else:

    class TestHypothesisGateModel(unittest.TestCase):
        @unittest.skip("hypothesis not installed")
        def test_hypothesis_state_machine(self) -> None:
            pass


if __name__ == "__main__":
    unittest.main()
