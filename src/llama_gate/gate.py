"""Proxy-side admission control with token budgeting and AIMD concurrency."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Mapping
from dataclasses import dataclass, field

from .config import GateConfig

logger = logging.getLogger("llama-gate")


@dataclass
class Lease:
    """Track an in-flight request's token budget and timing."""

    call_id: str
    estimated_tokens: int
    acquired_at: float
    ttft: float | None = None  # Time to first token (seconds)
    last_token_at: float | None = None
    itl_samples: list[float] = field(default_factory=list)  # Inter-token latency samples

    @property
    def age(self) -> float:
        return time.monotonic() - self.acquired_at


@dataclass
class QueueEntry:
    """A request waiting in the admission queue."""

    call_id: str
    estimated_tokens: int
    enqueued_at: float
    is_background: bool = False
    queue_timeout: float | None = None
    session_id: str | None = None


# --- Fast-lane thinking/reasoning detection (task t_63668bab) ---------------

# Reasoning-effort values that explicitly request NO reasoning. Anything else
# (medium/high/xhigh, or any unknown value) is treated as thinking.
_NO_REASONING_EFFORTS = frozenset({"none", "off", "disabled", "false"})


def _effort_is_thinking(value: object) -> bool:
    """True unless ``value`` is a string naming an explicit no-reasoning effort."""
    if isinstance(value, str) and value.strip().lower() in _NO_REASONING_EFFORTS:
        return False
    return True


def detect_thinking_request(body: object) -> bool:
    """Detect whether a request body asks for reasoning/thinking output.

    Detection rule (documented; conservative — unknown shapes count as
    thinking so they never take the fast lane):

    1. ``chat_template_kwargs.enable_thinking`` / ``thinking`` / ``reasoning``
       set to a truthy value (bool or non-empty string) -> thinking.
    2. ``reasoning_effort`` present and not an explicit no-reasoning value
       (``none``/``off``/``disabled``/``false``, case-insensitive) -> thinking.
    3. ``chat_template_kwargs.reasoning_effort`` with the same rule.
    4. Top-level ``reasoning`` / ``thinking`` dict with a truthy
       ``enabled`` / ``effort`` member -> thinking.
    5. A ``reasoning`` / ``thinking`` key holding a non-empty string ->
       thinking.

    Absent keys and non-mapping bodies are NOT thinking.
    """
    if not isinstance(body, Mapping):
        return False

    ctk = body.get("chat_template_kwargs")
    if isinstance(ctk, Mapping):
        for key in ("enable_thinking", "thinking", "reasoning"):
            value = ctk.get(key)
            if isinstance(value, bool):
                if value:
                    return True
            elif isinstance(value, str) and value.strip():
                return True
        if "reasoning_effort" in ctk and _effort_is_thinking(ctk["reasoning_effort"]):
            return True

    if "reasoning_effort" in body and _effort_is_thinking(body["reasoning_effort"]):
        return True

    for key in ("reasoning", "thinking"):
        value = body.get(key)
        if isinstance(value, Mapping):
            enabled = value.get("enabled")
            if isinstance(enabled, bool):
                if enabled:
                    return True
            if "effort" in value and _effort_is_thinking(value["effort"]):
                return True
        elif isinstance(value, str) and value.strip():
            return True

    return False


class BasaltAdmissionGate:
    """
    Proxy-side admission control for Basalt (no /slots endpoint).

    Admission decisions are driven by:
    1. **Token budget**: in_flight_tokens + estimated_tokens <= token_budget
    2. **AIMD concurrency**: dynamic limit based on measured inter-token latency (ITL)
    3. **Queue timeout**: requests wait up to queue_timeout, then get 429

    AIMD growth:
    - Start at min_concurrency (default 1)
    - Grow by 1 when ITL < itl_ceiling_s (healthy)
    - Shrink by 1 when ITL >= itl_ceiling_s (violation)
    - Never exceed max_concurrency (default 4)
    """

    def __init__(self, config: GateConfig) -> None:
        self.config = config
        self._lock = asyncio.Lock()
        self._cond = asyncio.Condition(self._lock)

        # Token budget tracking
        self.in_flight_tokens: int = 0
        self.in_flight_leases: dict[str, Lease] = {}
        # Per-call accounting: resolved caller session id, keyed by call_id.
        # Mirrors in_flight_leases; popped on release/reclaim so records never leak.
        self.session_by_call: dict[str, str] = {}

        # AIMD concurrency control
        self.current_concurrency: int = config.min_concurrency
        self.last_itl_sample: float | None = None
        # Rate-limit AIMD adjustments: at most one per cooldown window
        self._last_aimd_update: float = 0.0
        self._aimd_cooldown_s: float = 2.0

        # Queue management
        self.waiting_queue: list[QueueEntry] = []

        # Metrics
        self.metrics_requests_total: int = 0
        self.metrics_timeouts_total: int = 0
        self.metrics_reclaimed_total: int = 0
        self.metrics_fast_lane_total: int = 0

        # Watchdog task
        self._watchdog_task: asyncio.Task | None = None
        self._running = False

    async def start(self) -> None:
        """Start the watchdog task for lease reclamation."""
        if self._running:
            return
        self._running = True
        self._watchdog_task = asyncio.create_task(self._watchdog_loop())
        logger.info(
            "BasaltAdmissionGate started: token_budget=%d, concurrency=%d-%d, itl_ceiling=%.3fs",
            self.config.token_budget,
            self.config.min_concurrency,
            self.config.max_concurrency,
            self.config.itl_ceiling_s,
        )

    async def stop(self) -> None:
        """Stop the watchdog task."""
        self._running = False
        if self._watchdog_task:
            self._watchdog_task.cancel()
            try:
                await self._watchdog_task
            except asyncio.CancelledError:
                pass

    async def _watchdog_loop(self) -> None:
        """Reclaim stale leases that exceed watchdog_ttl."""
        while self._running:
            try:
                await asyncio.sleep(30.0)  # Check every 30s
                await self._reclaim_stale_leases()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.error("Watchdog error: %s", exc)

    async def _reclaim_stale_leases(self) -> None:
        """Reclaim leases older than watchdog_ttl."""
        async with self._lock:
            now = time.monotonic()
            stale_ids = [
                call_id
                for call_id, lease in self.in_flight_leases.items()
                if lease.age > self.config.watchdog_ttl
            ]
            for call_id in stale_ids:
                lease = self.in_flight_leases.pop(call_id)
                self.session_by_call.pop(call_id, None)
                self.in_flight_tokens -= lease.estimated_tokens
                self.metrics_reclaimed_total += 1
                logger.warning(
                    "Reclaimed stale lease %s (age=%.1fs, tokens=%d)",
                    call_id,
                    lease.age,
                    lease.estimated_tokens,
                )
            if stale_ids:
                self._cond.notify_all()

    def _can_admit_locked(self, entry: QueueEntry) -> bool:
        """Check if a queue entry can be admitted (must hold lock)."""
        # Idle bypass: when the gate is completely idle, admit unconditionally
        # so a solo oversized request (e.g. 165k-192k tokens vs 160k budget)
        # runs instead of 429-looping forever.
        if not self.in_flight_leases:
            return True

        # Check concurrency limit
        if len(self.in_flight_leases) >= self.current_concurrency:
            return False

        # Check token budget
        if self.in_flight_tokens + entry.estimated_tokens > self.config.token_budget:
            return False

        # Background requests: no interactive waiters ahead
        if entry.is_background:
            if any(not q.is_background for q in self.waiting_queue):
                return False

        return True

    def _admit_if_possible_locked(self, call_id: str) -> bool:
        """Try to admit this specific request if possible (must hold lock). Returns True if admitted."""
        # Already admitted?
        if call_id in self.in_flight_leases:
            return True

        # Find this request in the queue
        entry = next((q for q in self.waiting_queue if q.call_id == call_id), None)
        if entry is None:
            return False  # Not in queue (already timed out or never enqueued)

        # Check if admissible
        if not self._can_admit_locked(entry):
            return False

        # Admit it
        self.waiting_queue.remove(entry)
        self._admit_now(call_id, entry.estimated_tokens, entry.is_background, entry.session_id)
        self._cond.notify_all()
        return True

    async def acquire(
        self,
        call_id: str,
        estimated_tokens: int,
        *,
        is_background: bool = False,
        queue_timeout: float | None = None,
        session_id: str | None = None,
        is_thinking: bool = False,
        max_tokens: int = 0,
    ) -> str:
        """
        Acquire admission for a request.

        Returns the call_id on success. Raises asyncio.TimeoutError if the
        request waits longer than queue_timeout without admission.

        Args:
            session_id: Resolved caller session id recorded for accounting
                (attributability of budget consumption per caller). Popped
                symmetrically on release/reclaim.
            is_thinking: True when the request asks for reasoning/thinking
                output (see detect_thinking_request); thinking requests never
                take the fast lane.
            max_tokens: Requested completion budget (max_tokens /
                max_completion_tokens); added to estimated_tokens for the
                fast-lane size estimate.
        """
        async with self._cond:
            # Fast lane (Phase 4 prep): small, non-thinking requests bypass
            # the token budget and AIMD concurrency machinery entirely.
            # Size estimate = prompt tokens + requested completion budget.
            # Thinking/reasoning requests never take the fast lane.
            if (
                self.config.fast_lane_enabled
                and not is_thinking
                and estimated_tokens + max_tokens < self.config.fast_lane_max_tokens
            ):
                self.metrics_requests_total += 1
                self.metrics_fast_lane_total += 1
                self._admit_now(call_id, estimated_tokens, is_background, session_id)
                return call_id

            # Enqueue the request
            entry = QueueEntry(
                call_id=call_id,
                estimated_tokens=estimated_tokens,
                enqueued_at=time.monotonic(),
                is_background=is_background,
                queue_timeout=(
                    queue_timeout if queue_timeout is not None else self.config.queue_timeout
                ),
                session_id=session_id,
            )
            self.waiting_queue.append(entry)
            self.metrics_requests_total += 1

            logger.debug(
                "Enqueued %s: tokens=%d, queue_depth=%d, in_flight=%d, concurrency=%d/%d",
                call_id,
                estimated_tokens,
                len(self.waiting_queue),
                len(self.in_flight_leases),
                self.current_concurrency,
                self.config.max_concurrency,
            )

            # Try to admit immediately (may fit under budget/concurrency)
            admitted = self._admit_if_possible_locked(call_id)
            if admitted:
                return call_id

            # Wait for admission or timeout
            try:
                await asyncio.wait_for(
                    self._wait_for_admission(call_id),
                    timeout=entry.queue_timeout,
                )
                return call_id
            except asyncio.TimeoutError:
                self.waiting_queue = [q for q in self.waiting_queue if q.call_id != call_id]
                self.metrics_timeouts_total += 1
                self._cond.notify_all()
                logger.info(
                    "Queue timeout for %s (session=%s): waited %.1fs, queue_depth=%d",
                    call_id,
                    session_id or "-",
                    entry.queue_timeout,
                    len(self.waiting_queue),
                )
                raise
            except BaseException:
                # Client disconnect / task cancellation: remove the ghost queue
                # entry so it cannot block background admission or leak a lease.
                self.waiting_queue = [q for q in self.waiting_queue if q.call_id != call_id]
                self._cond.notify_all()
                logger.info(
                    "Cancelled while queued: %s (queue_depth=%d)",
                    call_id,
                    len(self.waiting_queue),
                )
                raise

    def _admit_now(
        self,
        call_id: str,
        estimated_tokens: int,
        is_background: bool,
        session_id: str | None = None,
    ) -> None:
        """Admit a request immediately (must hold lock)."""
        lease = Lease(
            call_id=call_id,
            estimated_tokens=estimated_tokens,
            acquired_at=time.monotonic(),
        )
        self.in_flight_leases[call_id] = lease
        self.in_flight_tokens += estimated_tokens
        if session_id:
            self.session_by_call[call_id] = session_id

        logger.debug(
            "Admitted %s (session=%s): tokens=%d, in_flight_tokens=%d/%d, concurrency=%d/%d",
            call_id,
            session_id or "-",
            estimated_tokens,
            self.in_flight_tokens,
            self.config.token_budget,
            len(self.in_flight_leases),
            self.current_concurrency,
        )

    async def _wait_for_admission(self, call_id: str) -> None:
        """Wait until the request is admitted or cancelled."""
        while True:
            # Check if already admitted (fast lane or queue processing)
            if call_id in self.in_flight_leases:
                return

            # Try to admit from queue (this request may now be admissible)
            await self._try_admit_queue()

            # Re-check after admission attempt
            if call_id in self.in_flight_leases:
                return

            # Wait for state change (release, timeout, or cancellation)
            await self._cond.wait()

    async def _try_admit_queue(self) -> None:
        """Try to admit requests from the queue (must hold lock)."""
        # Sort queue: interactive first, then background; FIFO within each lane
        self.waiting_queue.sort(
            key=lambda q: (1 if q.is_background else 0, q.enqueued_at)
        )

        # Try to admit as many as possible
        while self.waiting_queue:
            entry = self.waiting_queue[0]
            if not self._can_admit_locked(entry):
                break

            self.waiting_queue.pop(0)
            self._admit_now(entry.call_id, entry.estimated_tokens, entry.is_background, entry.session_id)
            # Notify all waiters (not just one) since multiple may now be admissible
            self._cond.notify_all()

    async def release(self, call_id: str, *, ttft: float | None = None) -> None:
        """
        Release a lease.

        Args:
            call_id: The request identifier.
            ttft: Time to first token in seconds (recorded for observability
                only; AIMD is driven strictly by ITL samples, never TTFT —
                TTFT includes prompt prefill and would always violate the
                35ms ITL ceiling).
        """
        async with self._lock:
            lease = self.in_flight_leases.pop(call_id, None)
            if lease is None:
                return  # Already released or reclaimed

            self.session_by_call.pop(call_id, None)
            self.in_flight_tokens -= lease.estimated_tokens
            if ttft is not None:
                lease.ttft = ttft

            logger.debug(
                "Released %s: tokens=%d, in_flight_tokens=%d, concurrency=%d/%d",
                call_id,
                lease.estimated_tokens,
                self.in_flight_tokens,
                len(self.in_flight_leases),
                self.current_concurrency,
            )

            # Notify waiters
            self._cond.notify_all()

    def record_token(self, call_id: str) -> None:
        """Record an inter-token latency sample for a streaming request.

        Synchronous by design: the proxy calls this per streamed chunk on a
        single event loop. No awaits inside, so no lock is needed and no
        per-chunk asyncio task is spawned. AIMD updates are rate-limited to
        one adjustment per cooldown window to prevent wild oscillation.
        """
        lease = self.in_flight_leases.get(call_id)
        if lease is None:
            return

        now = time.monotonic()
        if lease.last_token_at is not None:
            itl = now - lease.last_token_at
            lease.itl_samples.append(itl)
            self.last_itl_sample = itl

            # Rate-limited AIMD: at most one update per cooldown window
            if (
                len(lease.itl_samples) >= 3
                and now - self._last_aimd_update >= self._aimd_cooldown_s
            ):
                recent_itl = sum(lease.itl_samples[-3:]) / 3
                self._update_concurrency(recent_itl)
                self._last_aimd_update = now

        lease.last_token_at = now

    def _update_concurrency(self, itl: float) -> None:
        """Update AIMD concurrency based on measured ITL (must hold lock)."""
        old_concurrency = self.current_concurrency

        if itl < self.config.itl_ceiling_s:
            # Healthy: grow by 1
            if self.current_concurrency < self.config.max_concurrency:
                self.current_concurrency += 1
        else:
            # Violation: shrink by 1
            if self.current_concurrency > self.config.min_concurrency:
                self.current_concurrency -= 1

        if self.current_concurrency != old_concurrency:
            logger.info(
                "AIMD concurrency: %d -> %d (itl=%.4fs, ceiling=%.4fs)",
                old_concurrency,
                self.current_concurrency,
                itl,
                self.config.itl_ceiling_s,
            )

    def check_session_accounting(self) -> None:
        """Verify no session accounting records leaked past lease lifetime.

        Diagnostic helper (used by tests): every key in ``session_by_call``
        must have a matching live lease.
        """
        leaked = set(self.session_by_call.keys()) - set(self.in_flight_leases.keys())
        if leaked:
            raise AssertionError(
                f"leaked session accounting records (no matching lease): {sorted(leaked)}"
            )

    def snapshot(self) -> dict[str, object]:
        """Return a snapshot of the gate state for /health and /metrics."""
        return {
            "in_flight_tokens": self.in_flight_tokens,
            "token_budget": self.config.token_budget,
            "current_concurrency": self.current_concurrency,
            "min_concurrency": self.config.min_concurrency,
            "max_concurrency": self.config.max_concurrency,
            "itl_ceiling_s": self.config.itl_ceiling_s,
            "last_itl_sample": self.last_itl_sample,
            "waiting_queue_depth": len(self.waiting_queue),
            "in_flight_leases": len(self.in_flight_leases),
            "metrics_requests_total": self.metrics_requests_total,
            "metrics_timeouts_total": self.metrics_timeouts_total,
            "metrics_reclaimed_total": self.metrics_reclaimed_total,
            "metrics_fast_lane_total": self.metrics_fast_lane_total,
        }