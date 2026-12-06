"""Slot-aware dynamic admission controller with FIFO anti-starvation and watchdog recovery."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable, Mapping
from typing import Any, Protocol

from .config import GateConfig

logger = logging.getLogger("llama-gate")


class SlotsClient(Protocol):
    """Minimal async HTTP client interface needed for upstream /slots inspection."""

    async def get(self, url: str, *, timeout: float | None = None) -> Any: ...


class DynamicAdmissionGate:
    """Token-budget admission gate isolating deep prompts from concurrent small prompts.

    - Small requests (``tokens < deep_threshold``) may run concurrently up to
      ``max_parallel_small`` slots, provided no deep request is running or queued ahead.
    - Deep requests (``tokens >= deep_threshold``) acquire solitary exclusive access
      once they reach the head of the waiting queue and all active slots drain.
    """

    def __init__(
        self,
        deep_threshold: int = 50_000,
        max_parallel_small: int = 2,
        watchdog_ttl: float = 300.0,
        queue_timeout: float = 20.0,
        *,
        deep_threshold_explicit: bool = False,
        max_small_explicit: bool = False,
        deep_threshold_ratio: float = 0.38,
        retry_after_min: float = 5.0,
        retry_after_max: float = 60.0,
        retry_after_min_remaining: float = 2.0,
        ema_seed: float = 10.0,
        ema_alpha: float = 0.15,
        ema_min_duration: float = 0.5,
        discovery_timeout: float = 3.0,
        probe_timeout: float = 2.0,
        default_n_ctx: int = 131_072,
        queue_poll_interval: float = 1.0,
        override_log_interval: float = 86_400.0,
        max_background: int | None = None,
        background_reserve_slots: int = 0,
        background_queue_timeout: float | None = None,
        peer_slots_url: str | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.deep_threshold = deep_threshold
        self.max_parallel_small = max_parallel_small
        self.watchdog_ttl = watchdog_ttl
        self.queue_timeout = queue_timeout
        self.deep_threshold_explicit = deep_threshold_explicit
        self.max_small_explicit = max_small_explicit
        self.deep_threshold_ratio = deep_threshold_ratio
        self.retry_after_min = retry_after_min
        self.retry_after_max = retry_after_max
        self.retry_after_min_remaining = retry_after_min_remaining
        self.ema_alpha = ema_alpha
        self.ema_min_duration = ema_min_duration
        self.discovery_timeout = discovery_timeout
        self.probe_timeout = probe_timeout
        self.default_n_ctx = default_n_ctx
        self.queue_poll_interval = queue_poll_interval
        self.override_log_interval = override_log_interval
        self.max_background = max_background
        self.background_reserve_slots = background_reserve_slots
        self.background_queue_timeout = background_queue_timeout
        self.peer_slots_url = peer_slots_url
        self._clock = clock

        self.active_small: int = 0
        self.active_deep: int = 0
        self.active_background: int = 0
        self.background_calls: set[str] = set()
        self.peer_busy: bool = False
        self.waiting_queue: list[tuple[str, bool, float]] = []
        self.in_flight: dict[str, tuple[bool, float]] = {}
        self._cond: asyncio.Condition | None = None
        self.turn_duration_ema: float = ema_seed

        self.metrics_requests_total: dict[str, int] = {"small": 0, "deep": 0}
        self.metrics_reclaimed_total: int = 0
        self.metrics_timeouts_total: int = 0
        self.metrics_reconciliations_total: int = 0

        self.discovered_slots: int | None = None
        self.discovered_n_ctx: int | None = None
        self.discovered_deep_threshold: int | None = None
        self._discovered_once: bool = False
        self._last_discovery_signature: tuple[int, int, int, int] | None = None
        self._last_override_log_at: float | None = None

    @classmethod
    def from_config(
        cls,
        config: GateConfig,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> DynamicAdmissionGate:
        """Instantiate a DynamicAdmissionGate from a validated GateConfig."""
        return cls(
            deep_threshold=config.deep_threshold,
            max_parallel_small=config.max_parallel_small,
            watchdog_ttl=config.watchdog_ttl,
            queue_timeout=config.queue_timeout,
            deep_threshold_explicit=config.deep_threshold_explicit,
            max_small_explicit=config.max_small_explicit,
            deep_threshold_ratio=config.deep_threshold_ratio,
            retry_after_min=config.retry_after_min,
            retry_after_max=config.retry_after_max,
            retry_after_min_remaining=config.retry_after_min_remaining,
            ema_seed=config.ema_seed,
            ema_alpha=config.ema_alpha,
            ema_min_duration=config.ema_min_duration,
            discovery_timeout=config.discovery_timeout,
            probe_timeout=config.probe_timeout,
            default_n_ctx=config.default_n_ctx,
            queue_poll_interval=config.queue_poll_interval,
            override_log_interval=config.override_log_interval,
            max_background=config.max_background,
            background_reserve_slots=config.background_reserve_slots,
            background_queue_timeout=config.background_queue_timeout,
            peer_slots_url=config.peer_slots_url,
            clock=clock,
        )

    def get_cond(self) -> asyncio.Condition:
        """Lazily create the asyncio Condition within the active event loop."""
        if self._cond is None:
            self._cond = asyncio.Condition()
        return self._cond

    def active_overrides(self) -> dict[str, dict[str, Any]]:
        """Describe explicit configuration overrides compared against discovered values."""
        overrides: dict[str, dict[str, Any]] = {}
        if self.max_small_explicit:
            overrides["max_parallel_small"] = {
                "configured": self.max_parallel_small,
                "discovered": self.discovered_slots,
                "differs": (
                    self.discovered_slots is not None
                    and self.max_parallel_small != self.discovered_slots
                ),
            }
        if self.deep_threshold_explicit:
            overrides["deep_threshold"] = {
                "configured": self.deep_threshold,
                "discovered": self.discovered_deep_threshold,
                "differs": (
                    self.discovered_deep_threshold is not None
                    and self.deep_threshold != self.discovered_deep_threshold
                ),
            }
        return overrides

    def _log_active_overrides(self, *, context: str, n_ctx: int) -> None:
        for name, info in self.active_overrides().items():
            configured = info["configured"]
            discovered = info["discovered"]
            if name == "max_parallel_small":
                if info["differs"]:
                    logger.warning(
                        "%s: max_parallel_small=%d (override) differs from upstream /slots discovered value=%d",
                        context,
                        configured,
                        discovered,
                    )
                else:
                    logger.info(
                        "%s: max_parallel_small=%d (override) matches upstream /slots discovered value=%d",
                        context,
                        configured,
                        discovered,
                    )
            elif name == "deep_threshold":
                if info["differs"]:
                    logger.warning(
                        "%s: deep_threshold=%d (override) differs from auto-discovered value=%d "
                        "(n_ctx=%d * ratio=%.2f)",
                        context,
                        configured,
                        discovered,
                        n_ctx,
                        self.deep_threshold_ratio,
                    )
                else:
                    logger.info(
                        "%s: deep_threshold=%d (override) matches auto-discovered value=%d "
                        "(n_ctx=%d * ratio=%.2f)",
                        context,
                        configured,
                        discovered,
                        n_ctx,
                        self.deep_threshold_ratio,
                    )

    def _reclaim_stale_leases_locked(self) -> int:
        now = self._clock()
        stale = [
            cid
            for cid, (_, lease_t) in self.in_flight.items()
            if now - lease_t > self.watchdog_ttl
        ]
        for cid in stale:
            was_deep, _ = self.in_flight.pop(cid)
            if cid in self.background_calls:
                self.background_calls.discard(cid)
                self.active_background = max(0, self.active_background - 1)
            if was_deep:
                self.active_deep = max(0, self.active_deep - 1)
            else:
                self.active_small = max(0, self.active_small - 1)
            self.metrics_reclaimed_total += 1
            logger.warning("Watchdog reclaimed stale lease %s (was_deep=%s)", cid, was_deep)
        return len(stale)

    def reclaim_stale_leases(self) -> int:
        """Forcibly reclaim any in-flight lease older than ``watchdog_ttl``."""
        return self._reclaim_stale_leases_locked()

    async def discover_upstream(self, client: SlotsClient) -> bool:
        """Auto-discover slot count and context size from upstream ``/slots``."""
        try:
            resp = await client.get("/slots", timeout=self.discovery_timeout)
            if resp.status_code != 200:
                return False
            slots = resp.json()
            if not isinstance(slots, list) or len(slots) == 0:
                return False

            total_slots = len(slots)
            first_slot = slots[0]
            raw_n_ctx = (
                first_slot.get("n_ctx", self.default_n_ctx)
                if isinstance(first_slot, Mapping)
                else self.default_n_ctx
            )
            n_ctx = (
                raw_n_ctx
                if isinstance(raw_n_ctx, int) and not isinstance(raw_n_ctx, bool) and raw_n_ctx > 0
                else self.default_n_ctx
            )
            discovered_deep = max(1, int(n_ctx * self.deep_threshold_ratio))

            cond = self.get_cond()
            async with cond:
                prev_slots = self.max_parallel_small
                prev_threshold = self.deep_threshold

                self.discovered_slots = total_slots
                self.discovered_n_ctx = n_ctx
                self.discovered_deep_threshold = discovered_deep

                if not self.max_small_explicit:
                    self.max_parallel_small = total_slots
                if not self.deep_threshold_explicit:
                    self.deep_threshold = discovered_deep

                changed = (
                    self.max_parallel_small != prev_slots
                    or self.deep_threshold != prev_threshold
                )
                if changed:
                    cond.notify_all()

                signature = (total_slots, n_ctx, self.max_parallel_small, self.deep_threshold)
                now = self._clock()
                overrides = self.active_overrides()
                small_src = "override" if self.max_small_explicit else "auto"
                deep_src = "override" if self.deep_threshold_explicit else "auto"

                if signature != self._last_discovery_signature:
                    logger.info(
                        "Discovered upstream llama-server topology: slots=%d, n_ctx=%d | "
                        "max_parallel_small=%d (%s), deep_threshold=%d (%s)",
                        total_slots,
                        n_ctx,
                        self.max_parallel_small,
                        small_src,
                        self.deep_threshold,
                        deep_src,
                    )
                    if overrides:
                        self._log_active_overrides(context="Override active", n_ctx=n_ctx)
                        self._last_override_log_at = now
                elif (
                    overrides
                    and self.override_log_interval > 0
                    and (
                        self._last_override_log_at is None
                        or now - self._last_override_log_at >= self.override_log_interval
                    )
                ):
                    self._log_active_overrides(context="Periodic override audit", n_ctx=n_ctx)
                    self._last_override_log_at = now
                else:
                    logger.debug(
                        "Refreshed upstream topology (unchanged): slots=%d, n_ctx=%d, "
                        "max_parallel_small=%d, deep_threshold=%d",
                        total_slots,
                        n_ctx,
                        self.max_parallel_small,
                        self.deep_threshold,
                    )

                self._last_discovery_signature = signature
                self._discovered_once = True
            return True
        except Exception as exc:
            logger.warning("Could not auto-discover upstream specs (using current settings): %s", exc)
            return False

    async def probe_peer_slots(self, client: SlotsClient) -> bool:
        """Probe optional peer_slots_url and update fail-open peer_busy state."""
        cond = self.get_cond()
        if not self.peer_slots_url:
            async with cond:
                prev = self.peer_busy
                self.peer_busy = False
                if prev:
                    cond.notify_all()
            return False

        busy = False
        try:
            resp = await client.get(self.peer_slots_url, timeout=self.probe_timeout)
            if resp.status_code == 200:
                slots = resp.json()
                if isinstance(slots, list):
                    busy = any(
                        isinstance(slot, Mapping) and bool(slot.get("is_processing", False))
                        for slot in slots
                    )
        except Exception as exc:
            logger.debug("Peer /slots probe failed (%s); failing open: %s", self.peer_slots_url, exc)
            busy = False

        async with cond:
            prev = self.peer_busy
            self.peer_busy = busy
            if prev != busy and not busy:
                cond.notify_all()
        return busy

    async def reconcile_active_slots(self, client: SlotsClient) -> bool:
        """Reclaim expired leases and cross-check counters against physical ``/slots``."""
        cond = self.get_cond()
        async with cond:
            if self._reclaim_stale_leases_locked() > 0:
                cond.notify_all()

        if self.peer_slots_url:
            await self.probe_peer_slots(client)

        try:
            resp = await client.get("/slots", timeout=self.probe_timeout)
            if resp.status_code != 200:
                return False
            slots = resp.json()
            if not isinstance(slots, list):
                return False

            upstream_active = sum(
                1 for slot in slots if isinstance(slot, Mapping) and slot.get("is_processing", False)
            )
            async with cond:
                if self._reclaim_stale_leases_locked() > 0:
                    cond.notify_all()
                if (
                    upstream_active == 0
                    and len(self.in_flight) == 0
                    and (self.active_small > 0 or self.active_deep > 0 or self.active_background > 0)
                ):
                    logger.warning(
                        "Reconciled out-of-sync gate state with physical /slots: small=%d->0, deep=%d->0, bg=%d->0",
                        self.active_small,
                        self.active_deep,
                        self.active_background,
                    )
                    self.active_small = 0
                    self.active_deep = 0
                    self.active_background = 0
                    waiting_ids = {cid for cid, _, _ in self.waiting_queue}
                    self.background_calls.intersection_update(waiting_ids)
                    self.metrics_reconciliations_total += 1
                    cond.notify_all()
                    return True
            return False
        except Exception as exc:
            logger.debug("Upstream /slots reconciliation probe failed: %s", exc)
            return False

    def _can_admit_locked(self, idx: int) -> bool:
        """Evaluate whether ``waiting_queue[idx]`` is eligible for admission right now."""
        cid, is_deep, _ = self.waiting_queue[idx]
        is_bg = cid in self.background_calls

        if not is_bg:
            if is_deep:
                has_interactive_ahead = any(
                    c not in self.background_calls for c, _, _ in self.waiting_queue[:idx]
                )
                return not has_interactive_ahead and self.active_deep == 0 and self.active_small == 0
            has_interactive_deep_ahead = any(
                d and (c not in self.background_calls) for c, d, _ in self.waiting_queue[:idx]
            )
            return (
                self.active_deep == 0
                and self.active_small < self.max_parallel_small
                and not has_interactive_deep_ahead
            )

        if any(c not in self.background_calls for c, _, _ in self.waiting_queue):
            return False
        if self.peer_busy:
            return False
        if self.max_background is not None and self.active_background >= self.max_background:
            return False
        if is_deep:
            return idx == 0 and self.active_deep == 0 and self.active_small == 0
        bg_slot_ceiling = max(1, self.max_parallel_small - self.background_reserve_slots)
        has_bg_deep_ahead = any(d for _, d, _ in self.waiting_queue[:idx])
        return (
            self.active_deep == 0
            and self.active_small < bg_slot_ceiling
            and not has_bg_deep_ahead
        )

    def effective_queue_timeout(
        self, timeout: float | None = None, *, priority: str = "interactive"
    ) -> float:
        """Resolve effective queue timeout considering per-request and background overrides."""
        if timeout is not None:
            return timeout
        is_bg = (priority or "interactive").strip().lower() == "background"
        if is_bg and self.background_queue_timeout is not None:
            return self.background_queue_timeout
        return self.queue_timeout

    async def acquire(
        self,
        call_id: str,
        tokens: int,
        timeout: float | None = None,
        *,
        priority: str = "interactive",
    ) -> bool:
        """Acquire slot admission according to token-length isolation, priority, and FIFO ordering."""
        is_bg = (priority or "interactive").strip().lower() == "background"
        effective_timeout = self.effective_queue_timeout(timeout, priority=priority)
        cond = self.get_cond()
        is_deep = tokens >= self.deep_threshold

        async with cond:
            if call_id in self.in_flight or any(cid == call_id for cid, _, _ in self.waiting_queue):
                raise ValueError(f"Duplicate call_id in gate: {call_id}")

            if self._reclaim_stale_leases_locked() > 0:
                cond.notify_all()

            now = self._clock()
            if is_bg:
                self.background_calls.add(call_id)
            self.waiting_queue.append((call_id, is_deep, now))
            start_t = now

            if is_deep:
                self.metrics_requests_total["deep"] += 1
            else:
                self.metrics_requests_total["small"] += 1

            try:
                while True:
                    self._reclaim_stale_leases_locked()
                    idx = next(
                        (i for i, (cid, _, _) in enumerate(self.waiting_queue) if cid == call_id),
                        None,
                    )
                    if idx is None:
                        raise RuntimeError(f"call_id {call_id} unexpectedly dropped from waiting_queue")

                    if self._can_admit_locked(idx):
                        self.waiting_queue.pop(idx)
                        if is_deep:
                            self.active_deep += 1
                        else:
                            self.active_small += 1
                        if is_bg:
                            self.active_background += 1
                        self.in_flight[call_id] = (is_deep, self._clock())
                        cond.notify_all()
                        logger.info(
                            "Admitted %s (deep=%s, bg=%s, tokens=%d) | Active: small=%d, deep=%d, bg=%d | Queue: %d",
                            call_id,
                            is_deep,
                            is_bg,
                            tokens,
                            self.active_small,
                            self.active_deep,
                            self.active_background,
                            len(self.waiting_queue),
                        )
                        return is_deep

                    elapsed = self._clock() - start_t
                    remaining = effective_timeout - elapsed
                    if remaining <= 0:
                        self.metrics_timeouts_total += 1
                        raise asyncio.TimeoutError(
                            f"Admission queue timeout after {elapsed:.1f}s "
                            f"(tokens={tokens}, deep={is_deep}, priority={'background' if is_bg else 'interactive'})"
                        )

                    try:
                        await asyncio.wait_for(
                            cond.wait(),
                            timeout=min(remaining, self.queue_poll_interval),
                        )
                    except (asyncio.TimeoutError, TimeoutError):
                        pass
            finally:
                self.waiting_queue = [
                    (cid, d, t) for (cid, d, t) in self.waiting_queue if cid != call_id
                ]
                if call_id not in self.in_flight:
                    self.background_calls.discard(call_id)
                cond.notify_all()

    async def release(self, call_id: str) -> bool:
        """Idempotently release an active slot lease and wake queued waiters."""
        cond = self.get_cond()
        async with cond:
            if call_id not in self.in_flight:
                return False

            is_deep, lease_t = self.in_flight.pop(call_id)
            if call_id in self.background_calls:
                self.background_calls.discard(call_id)
                self.active_background = max(0, self.active_background - 1)
            duration = max(self.ema_min_duration, self._clock() - lease_t)
            self.turn_duration_ema = (
                (1.0 - self.ema_alpha) * self.turn_duration_ema + self.ema_alpha * duration
            )
            if is_deep:
                self.active_deep = max(0, self.active_deep - 1)
            else:
                self.active_small = max(0, self.active_small - 1)

            logger.info(
                "Released %s (deep=%s, dur=%.1fs, ema=%.1fs) | Active: small=%d, deep=%d, bg=%d | Queue: %d",
                call_id,
                is_deep,
                duration,
                self.turn_duration_ema,
                self.active_small,
                self.active_deep,
                self.active_background,
                len(self.waiting_queue),
            )
            cond.notify_all()
            return True

    def calculate_dynamic_retry_after(self) -> float:
        """Estimate seconds until a slot clears based on active leases and queue depth."""
        if not self.in_flight:
            return self.retry_after_min

        now = self._clock()
        remaining_estimates = [
            max(self.retry_after_min_remaining, self.turn_duration_ema - (now - lease_t))
            for _, lease_t in self.in_flight.values()
        ]
        next_slot_free = min(remaining_estimates)
        queue_depth = len(self.waiting_queue)
        slots = max(1, self.max_parallel_small)
        estimated_wait = next_slot_free + (queue_depth / slots) * self.turn_duration_ema
        return max(self.retry_after_min, min(self.retry_after_max, estimated_wait))

    def snapshot(self) -> dict[str, Any]:
        """Return a point-in-time dictionary of gate occupancy, thresholds, and overrides."""
        discovered = (
            None
            if self.discovered_slots is None
            else {
                "slots": self.discovered_slots,
                "n_ctx": self.discovered_n_ctx,
                "deep_threshold": self.discovered_deep_threshold,
            }
        )
        return {
            "active_small": self.active_small,
            "active_deep": self.active_deep,
            "active_background": self.active_background,
            "peer_busy": self.peer_busy,
            "waiting_queue_depth": len(self.waiting_queue),
            "deep_threshold": self.deep_threshold,
            "max_parallel_small": self.max_parallel_small,
            "discovered": discovered,
            "overrides": self.active_overrides(),
        }

    def check_invariants(self) -> None:
        """Verify runtime safety invariants; raises AssertionError if violated."""
        if self.active_small < 0:
            raise AssertionError(f"active_small negative: {self.active_small}")
        if not (0 <= self.active_deep <= 1):
            raise AssertionError(f"active_deep out of bounds [0, 1]: {self.active_deep}")
        if self.active_deep > 0 and self.active_small > 0:
            raise AssertionError(
                f"Mutual exclusion violated: active_deep={self.active_deep}, active_small={self.active_small}"
            )
        if self.active_background < 0 or self.active_background > self.active_small + self.active_deep:
            raise AssertionError(
                f"active_background out of bounds: {self.active_background} vs total {self.active_small + self.active_deep}"
            )

        in_flight_deep = sum(1 for is_deep, _ in self.in_flight.values() if is_deep)
        in_flight_small = sum(1 for is_deep, _ in self.in_flight.values() if not is_deep)
        in_flight_bg = sum(1 for cid in self.in_flight if cid in self.background_calls)
        if (
            in_flight_deep != self.active_deep
            or in_flight_small != self.active_small
            or in_flight_bg != self.active_background
        ):
            raise AssertionError(
                "Lease conservation violated: "
                f"counters=({self.active_small}, {self.active_deep}, bg={self.active_background}) "
                f"in_flight=({in_flight_small}, {in_flight_deep}, bg={in_flight_bg})"
            )

        queue_ids = [cid for cid, _, _ in self.waiting_queue]
        if len(queue_ids) != len(set(queue_ids)):
            raise AssertionError(f"Duplicate call_ids in waiting_queue: {queue_ids}")
        overlap = set(queue_ids) & set(self.in_flight.keys())
        if overlap:
            raise AssertionError(f"call_ids present in both waiting_queue and in_flight: {overlap}")

        if self.turn_duration_ema <= 0:
            raise AssertionError(f"turn_duration_ema must be > 0, got {self.turn_duration_ema}")
        retry_after = self.calculate_dynamic_retry_after()
        if not (self.retry_after_min <= retry_after <= self.retry_after_max):
            raise AssertionError(
                f"retry_after={retry_after} outside [{self.retry_after_min}, {self.retry_after_max}]"
            )
