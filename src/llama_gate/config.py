"""Configuration loading and validation for llama-gate."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from urllib.parse import urlparse

VALID_LOG_LEVELS = frozenset({"CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"})

DEFAULT_GATED_PATHS: tuple[str, ...] = (
    "/v1/chat/completions",
    "/v1/completions",
    "/completion",
    "/v1/messages",
    "/v1/responses",
)
RESERVED_PATHS: frozenset[str] = frozenset({"/health", "/metrics", "/slots"})

_TRUE_BOOL_VALUES = frozenset({"1", "true", "yes", "on"})
_FALSE_BOOL_VALUES = frozenset({"0", "false", "no", "off"})

# Fields derived from llama-server ``/slots`` topology discovery. Basalt exposes no
# ``/slots`` endpoint, so these settings are DEPRECATED and unused under the new
# proxy-side admission model; they are kept loadable for one release and will be
# removed outright in the /slots-removal task (see basalt-qwen4-nvfp4-migration.md,
# Phase 3). Do not add new consumers.
#
# NOTE (v0.3.1): max_background, background_queue_timeout, and peer_slots_url are
# no longer in this set — they are honored again per the Basalt admission review.
DEPRECATED_SLOT_DERIVED_FIELDS: frozenset[str] = frozenset(
    {
        "deep_threshold",
        "deep_threshold_explicit",
        "deep_threshold_ratio",
        "max_parallel_small",
        "max_small_explicit",
        "default_n_ctx",
        "reconcile_interval",
        "queue_poll_interval",
        "discovery_timeout",
        "override_log_interval",
        "background_reserve_slots",
    }
)


def _parse_int(environ: Mapping[str, str], key: str, default: int) -> tuple[int, bool]:
    if key not in environ:
        return default, False
    raw = environ[key].strip()
    try:
        return int(raw), True
    except ValueError as exc:
        raise ValueError(f"Invalid integer value for {key}: {environ[key]!r}") from exc


def _parse_float(environ: Mapping[str, str], key: str, default: float) -> tuple[float, bool]:
    if key not in environ:
        return default, False
    raw = environ[key].strip()
    try:
        return float(raw), True
    except ValueError as exc:
        raise ValueError(f"Invalid float value for {key}: {environ[key]!r}") from exc


def _parse_bool(environ: Mapping[str, str], key: str, default: bool) -> bool:
    if key not in environ:
        return default
    raw = environ[key].strip().lower()
    if raw in _TRUE_BOOL_VALUES:
        return True
    if raw in _FALSE_BOOL_VALUES:
        return False
    raise ValueError(f"Invalid boolean value for {key}: {environ[key]!r}")


def parse_optional_int(raw: str, *, key: str = "value") -> int | None:
    """Parse an int where empty, 'none', 'null', or '0' represents unbounded (None)."""
    cleaned = raw.strip().lower()
    if cleaned in {"", "none", "null"}:
        return None
    try:
        parsed = int(raw.strip())
    except ValueError as exc:
        raise ValueError(f"Invalid integer value for {key}: {raw!r}") from exc
    if parsed == 0:
        return None
    return parsed


def parse_optional_nonneg_float(raw: str, *, key: str = "value") -> float | None:
    """Parse a non-negative float where empty, 'none', or 'null' represents None (0.0 preserved)."""
    cleaned = raw.strip().lower()
    if cleaned in {"", "none", "null"}:
        return None
    try:
        return float(raw.strip())
    except ValueError as exc:
        raise ValueError(f"Invalid float value for {key}: {raw!r}") from exc


def parse_optional_float(raw: str, *, key: str = "value") -> float | None:
    """Parse a float where empty, 'none', 'null', or '0' represents unbounded (None)."""
    cleaned = raw.strip().lower()
    if cleaned in {"", "none", "null"}:
        return None
    try:
        parsed = float(raw.strip())
    except ValueError as exc:
        raise ValueError(f"Invalid float value for {key}: {raw!r}") from exc
    if parsed == 0.0:
        return None
    return parsed


def parse_gated_paths(raw: str) -> tuple[str, ...]:
    """Parse a comma-separated list of URL paths, preserving order without duplicates."""
    parts = [part.strip() for part in raw.split(",") if part.strip()]
    return tuple(dict.fromkeys(parts))


@dataclass
class GateConfig:
    """Runtime configuration for the llama-gate admission controller and proxy."""

    upstream_url: str = "http://127.0.0.1:1235"
    host: str = "127.0.0.1"
    port: int = 1233
    # --- Basalt proxy-side admission keys (v0.3.0+) ---
    token_budget: int = 160_000
    min_concurrency: int = 1
    max_concurrency: int = 4
    itl_ceiling_s: float = 0.035
    fast_lane_max_tokens: int = 8_000
    fast_lane_enabled: bool = True
    # --- Fast-lane concurrency ceiling (Basalt review fix #5) ---
    # Caps how many fast-lane requests may be admitted concurrently. 0 = use max_concurrency.
    fast_lane_max_concurrency: int = 0

    # --- Background lane (honored again in v0.3.1 per Basalt admission review) ---
    # Hard cap on concurrently-admitted background requests; None = unbounded.
    # Background requests without an explicit per-request timeout use
    # background_queue_timeout; None = inherit queue_timeout.
    max_background: int | None = None
    background_queue_timeout: float | None = None

    # --- Peer-slot probe (optional; off by default) ---
    # When peer_slots_url is set, the gate probes GET {peer_slots_url}/slots on
    # a short interval and throttles admission while the peer is busy.
    # Fail-open: probe errors never block admission.
    peer_slots_url: str | None = None
    peer_probe_interval_s: float = 2.0
    peer_probe_timeout_s: float = 2.0
    # --- DEPRECATED /slots-derived settings (kept loadable; removal pending) ---
    deep_threshold: int = 50_000
    deep_threshold_explicit: bool = False
    deep_threshold_ratio: float = 0.38
    max_parallel_small: int = 2
    max_small_explicit: bool = False
    queue_timeout: float = 20.0
    watchdog_ttl: float = 300.0
    reconcile_interval: float = 15.0
    connect_timeout: float = 5.0
    retry_after_min: float = 5.0
    retry_after_max: float = 60.0
    chars_per_token: float = 3.3
    log_level: str = "INFO"
    max_connections: int = 128
    max_keepalive_connections: int = 64
    gated_paths: tuple[str, ...] = DEFAULT_GATED_PATHS
    ema_seed: float = 10.0
    ema_alpha: float = 0.15
    ema_min_duration: float = 0.5
    retry_after_min_remaining: float = 2.0
    probe_timeout: float = 2.0
    discovery_timeout: float = 3.0
    read_timeout: float | None = None
    default_n_ctx: int = 131_072
    queue_poll_interval: float = 1.0
    override_log_interval: float = 86_400.0
    http_log_level: str = "WARNING"
    log_health_checks: bool = False
    background_reserve_slots: int = 0

    def __post_init__(self) -> None:
        self.validate()

    def validate(self) -> None:
        """Validate and normalize configuration values."""
        self.upstream_url = self.upstream_url.strip().rstrip("/")
        parsed = urlparse(self.upstream_url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError(
                f"upstream_url must be a valid http:// or https:// URL, got {self.upstream_url!r}"
            )

        self.host = self.host.strip()
        if not self.host:
            raise ValueError("host must be non-empty")

        if not (1 <= self.port <= 65535):
            raise ValueError(f"port must be between 1 and 65535, got {self.port}")

        if self.token_budget <= 0:
            raise ValueError(f"token_budget must be > 0, got {self.token_budget}")

        if self.min_concurrency < 1:
            raise ValueError(f"min_concurrency must be >= 1, got {self.min_concurrency}")

        if self.max_concurrency < 1:
            raise ValueError(f"max_concurrency must be >= 1, got {self.max_concurrency}")

        if self.min_concurrency > self.max_concurrency:
            raise ValueError(
                f"min_concurrency ({self.min_concurrency}) must be <= "
                f"max_concurrency ({self.max_concurrency})"
            )

        if self.itl_ceiling_s <= 0:
            raise ValueError(f"itl_ceiling_s must be > 0, got {self.itl_ceiling_s}")

        if self.fast_lane_max_tokens < 0:
            raise ValueError(
                f"fast_lane_max_tokens must be >= 0, got {self.fast_lane_max_tokens}"
            )

        if self.deep_threshold <= 0:
            raise ValueError(f"deep_threshold must be > 0, got {self.deep_threshold}")

        if not (0.0 < self.deep_threshold_ratio <= 1.0):
            raise ValueError(
                f"deep_threshold_ratio must be in (0.0, 1.0], got {self.deep_threshold_ratio}"
            )

        if self.max_parallel_small <= 0:
            raise ValueError(f"max_parallel_small must be > 0, got {self.max_parallel_small}")

        if self.queue_timeout <= 0:
            raise ValueError(f"queue_timeout must be > 0, got {self.queue_timeout}")

        if self.watchdog_ttl <= 0:
            raise ValueError(f"watchdog_ttl must be > 0, got {self.watchdog_ttl}")

        if self.reconcile_interval < 0:
            raise ValueError(
                f"reconcile_interval must be >= 0 (0 disables polling), got {self.reconcile_interval}"
            )

        if self.connect_timeout <= 0:
            raise ValueError(f"connect_timeout must be > 0, got {self.connect_timeout}")

        if self.read_timeout is not None and self.read_timeout <= 0:
            raise ValueError(f"read_timeout must be > 0 or None, got {self.read_timeout}")

        if self.probe_timeout <= 0:
            raise ValueError(f"probe_timeout must be > 0, got {self.probe_timeout}")

        if self.discovery_timeout <= 0:
            raise ValueError(f"discovery_timeout must be > 0, got {self.discovery_timeout}")

        if self.retry_after_min <= 0:
            raise ValueError(f"retry_after_min must be > 0, got {self.retry_after_min}")

        if self.retry_after_max < self.retry_after_min:
            raise ValueError(
                f"retry_after_max ({self.retry_after_max}) must be >= retry_after_min ({self.retry_after_min})"
            )

        if self.retry_after_min_remaining < 0:
            raise ValueError(
                f"retry_after_min_remaining must be >= 0, got {self.retry_after_min_remaining}"
            )

        if self.chars_per_token <= 0:
            raise ValueError(f"chars_per_token must be > 0, got {self.chars_per_token}")

        if self.max_connections <= 0:
            raise ValueError(f"max_connections must be > 0, got {self.max_connections}")

        if self.max_keepalive_connections < 0:
            raise ValueError(
                f"max_keepalive_connections must be >= 0, got {self.max_keepalive_connections}"
            )

        self.gated_paths = tuple(dict.fromkeys(self.gated_paths))
        if not self.gated_paths:
            raise ValueError("gated_paths must contain at least one path")
        for path in self.gated_paths:
            if not path.startswith("/") or any(ch.isspace() for ch in path):
                raise ValueError(
                    f"gated_paths entries must start with '/' and contain no whitespace, got {path!r}"
                )
            if path in RESERVED_PATHS:
                raise ValueError(f"gated_paths cannot include reserved endpoint {path!r}")

        if self.ema_seed <= 0:
            raise ValueError(f"ema_seed must be > 0, got {self.ema_seed}")

        if not (0.0 < self.ema_alpha <= 1.0):
            raise ValueError(f"ema_alpha must be in (0.0, 1.0], got {self.ema_alpha}")

        if self.ema_min_duration <= 0:
            raise ValueError(f"ema_min_duration must be > 0, got {self.ema_min_duration}")

        if self.default_n_ctx <= 0:
            raise ValueError(f"default_n_ctx must be > 0, got {self.default_n_ctx}")

        if self.queue_poll_interval <= 0:
            raise ValueError(f"queue_poll_interval must be > 0, got {self.queue_poll_interval}")

        if self.override_log_interval < 0:
            raise ValueError(
                f"override_log_interval must be >= 0 (0 disables periodic reminders), got {self.override_log_interval}"
            )

        if self.max_background is not None and self.max_background <= 0:
            raise ValueError(f"max_background must be > 0 or None, got {self.max_background}")

        if self.background_reserve_slots < 0:
            raise ValueError(
                f"background_reserve_slots must be >= 0, got {self.background_reserve_slots}"
            )

        if self.background_queue_timeout is not None and self.background_queue_timeout < 0:
            raise ValueError(
                f"background_queue_timeout must be >= 0 or None, got {self.background_queue_timeout}"
            )

        if self.fast_lane_max_concurrency < 0:
            raise ValueError(
                f"fast_lane_max_concurrency must be >= 0 (0 = use max_concurrency), "
                f"got {self.fast_lane_max_concurrency}"
            )

        if self.peer_probe_interval_s <= 0:
            raise ValueError(
                f"peer_probe_interval_s must be > 0, got {self.peer_probe_interval_s}"
            )

        if self.peer_probe_timeout_s <= 0:
            raise ValueError(
                f"peer_probe_timeout_s must be > 0, got {self.peer_probe_timeout_s}"
            )

        if self.peer_slots_url is not None:
            cleaned_peer = self.peer_slots_url.strip()
            if cleaned_peer.lower() in {"", "none", "null"}:
                self.peer_slots_url = None
            else:
                parsed_peer = urlparse(cleaned_peer)
                if parsed_peer.scheme not in {"http", "https"} or not parsed_peer.netloc:
                    raise ValueError(
                        f"peer_slots_url must be a valid http:// or https:// URL or None, got {self.peer_slots_url!r}"
                    )
                self.peer_slots_url = cleaned_peer

        normalized_level = self.log_level.strip().upper()
        if normalized_level not in VALID_LOG_LEVELS:
            raise ValueError(
                f"log_level must be one of {sorted(VALID_LOG_LEVELS)}, got {self.log_level!r}"
            )
        self.log_level = normalized_level

        normalized_http_level = self.http_log_level.strip().upper()
        if normalized_http_level not in VALID_LOG_LEVELS:
            raise ValueError(
                f"http_log_level must be one of {sorted(VALID_LOG_LEVELS)}, got {self.http_log_level!r}"
            )
        self.http_log_level = normalized_http_level

    def deprecated_keys_explicitly_set(self, environ: Mapping[str, str]) -> dict[str, str]:
        """Return mapping of deprecated env var names -> values that were explicitly set.

        Used to emit a single consolidated startup WARNING listing ignored keys
        and their Basalt replacement keys. Only checks keys in
        DEPRECATED_SLOT_DERIVED_FIELDS that are present in the environment.
        """
        result: dict[str, str] = {}
        # Map deprecated field names to their env var names
        field_to_env = {
            "deep_threshold": "LLAMA_GATE_DEEP_THRESHOLD",
            "deep_threshold_ratio": "LLAMA_GATE_DEEP_THRESHOLD_RATIO",
            "max_parallel_small": "LLAMA_GATE_MAX_SMALL",
            "default_n_ctx": "LLAMA_GATE_DEFAULT_N_CTX",
            "reconcile_interval": "LLAMA_GATE_RECONCILE_INTERVAL",
            "queue_poll_interval": "LLAMA_GATE_QUEUE_POLL_INTERVAL",
            "discovery_timeout": "LLAMA_GATE_DISCOVERY_TIMEOUT",
            "override_log_interval": "LLAMA_GATE_OVERRIDE_LOG_INTERVAL",
            "background_reserve_slots": "LLAMA_GATE_BACKGROUND_RESERVE_SLOTS",
        }
        for field in DEPRECATED_SLOT_DERIVED_FIELDS:
            if field in field_to_env:
                env_key = field_to_env[field]
                if env_key in environ:
                    result[env_key] = environ[env_key]
        return result

    def log_deprecated_keys_warning(self, environ: Mapping[str, str]) -> None:
        """Emit ONE consolidated startup WARNING for deprecated env vars that are set.

        Lists each ignored key and its Basalt replacement key (or "removed" when
        there is no replacement). No-op when no deprecated keys are present.
        """
        import logging

        ignored = self.deprecated_keys_explicitly_set(environ)
        if not ignored:
            return
        replacements = {
            "LLAMA_GATE_DEEP_THRESHOLD": "LLAMA_GATE_TOKEN_BUDGET",
            "LLAMA_GATE_DEEP_THRESHOLD_RATIO": "LLAMA_GATE_TOKEN_BUDGET",
            "LLAMA_GATE_MAX_SMALL": "LLAMA_GATE_MAX_CONCURRENCY",
            "LLAMA_GATE_DEFAULT_N_CTX": "LLAMA_GATE_TOKEN_BUDGET",
            "LLAMA_GATE_RECONCILE_INTERVAL": "removed (no /slots reconciliation under Basalt)",
            "LLAMA_GATE_QUEUE_POLL_INTERVAL": "removed (event-driven admission queue)",
            "LLAMA_GATE_DISCOVERY_TIMEOUT": "removed (no /slots discovery)",
            "LLAMA_GATE_OVERRIDE_LOG_INTERVAL": "removed (override auditing removed)",
            "LLAMA_GATE_BACKGROUND_RESERVE_SLOTS": "LLAMA_GATE_MAX_BACKGROUND",
        }
        parts = [
            f"{key}={ignored[key]} -> {replacements.get(key, 'removed')}"
            for key in sorted(ignored)
        ]
        logging.getLogger("llama-gate").warning(
            "Deprecated env vars ignored under Basalt admission: %s", "; ".join(parts)
        )

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> GateConfig:
        """Build a validated GateConfig from environment variables."""
        env = os.environ if environ is None else environ

        upstream_url = env.get("LLAMA_GATE_UPSTREAM_URL", cls.upstream_url)
        host = env.get("LLAMA_GATE_HOST", cls.host)
        port, _ = _parse_int(env, "LLAMA_GATE_PORT", cls.port)
        token_budget, _ = _parse_int(env, "LLAMA_GATE_TOKEN_BUDGET", cls.token_budget)
        min_concurrency, _ = _parse_int(env, "LLAMA_GATE_MIN_CONCURRENCY", cls.min_concurrency)
        max_concurrency, _ = _parse_int(env, "LLAMA_GATE_MAX_CONCURRENCY", cls.max_concurrency)
        itl_ceiling_s, _ = _parse_float(env, "LLAMA_GATE_ITL_CEILING_S", cls.itl_ceiling_s)
        fast_lane_max_tokens, _ = _parse_int(
            env, "LLAMA_GATE_FAST_LANE_MAX_TOKENS", cls.fast_lane_max_tokens
        )
        fast_lane_enabled = _parse_bool(
            env, "LLAMA_GATE_FAST_LANE_ENABLED", cls.fast_lane_enabled
        )
        fast_lane_max_concurrency, _ = _parse_int(
            env, "LLAMA_GATE_FAST_LANE_MAX_CONCURRENCY", cls.fast_lane_max_concurrency
        )
        max_background = (
            parse_optional_int(env["LLAMA_GATE_MAX_BACKGROUND"], key="LLAMA_GATE_MAX_BACKGROUND")
            if "LLAMA_GATE_MAX_BACKGROUND" in env
            else cls.max_background
        )
        background_queue_timeout = (
            parse_optional_nonneg_float(
                env["LLAMA_GATE_BACKGROUND_QUEUE_TIMEOUT"],
                key="LLAMA_GATE_BACKGROUND_QUEUE_TIMEOUT",
            )
            if "LLAMA_GATE_BACKGROUND_QUEUE_TIMEOUT" in env
            else cls.background_queue_timeout
        )
        peer_slots_url = env.get("LLAMA_GATE_PEER_SLOTS_URL", cls.peer_slots_url)
        peer_probe_interval_s, _ = _parse_float(
            env, "LLAMA_GATE_PEER_PROBE_INTERVAL_S", cls.peer_probe_interval_s
        )
        peer_probe_timeout_s, _ = _parse_float(
            env, "LLAMA_GATE_PEER_PROBE_TIMEOUT_S", cls.peer_probe_timeout_s
        )
        deep_threshold, deep_explicit = _parse_int(
            env, "LLAMA_GATE_DEEP_THRESHOLD", cls.deep_threshold
        )
        deep_threshold_ratio, _ = _parse_float(
            env, "LLAMA_GATE_DEEP_THRESHOLD_RATIO", cls.deep_threshold_ratio
        )
        max_parallel_small, max_small_explicit = _parse_int(
            env, "LLAMA_GATE_MAX_SMALL", cls.max_parallel_small
        )
        queue_timeout, _ = _parse_float(env, "LLAMA_GATE_QUEUE_TIMEOUT", cls.queue_timeout)
        watchdog_ttl, _ = _parse_float(env, "LLAMA_GATE_WATCHDOG_TTL", cls.watchdog_ttl)
        reconcile_interval, _ = _parse_float(
            env, "LLAMA_GATE_RECONCILE_INTERVAL", cls.reconcile_interval
        )
        connect_timeout, _ = _parse_float(env, "LLAMA_GATE_CONNECT_TIMEOUT", cls.connect_timeout)
        read_timeout = (
            parse_optional_float(env["LLAMA_GATE_READ_TIMEOUT"], key="LLAMA_GATE_READ_TIMEOUT")
            if "LLAMA_GATE_READ_TIMEOUT" in env
            else cls.read_timeout
        )
        probe_timeout, _ = _parse_float(env, "LLAMA_GATE_PROBE_TIMEOUT", cls.probe_timeout)
        discovery_timeout, _ = _parse_float(
            env, "LLAMA_GATE_DISCOVERY_TIMEOUT", cls.discovery_timeout
        )
        retry_after_min, _ = _parse_float(env, "LLAMA_GATE_RETRY_AFTER_MIN", cls.retry_after_min)
        retry_after_max, _ = _parse_float(env, "LLAMA_GATE_RETRY_AFTER_MAX", cls.retry_after_max)
        retry_after_min_remaining, _ = _parse_float(
            env, "LLAMA_GATE_RETRY_AFTER_MIN_REMAINING", cls.retry_after_min_remaining
        )
        chars_per_token, _ = _parse_float(env, "LLAMA_GATE_CHARS_PER_TOKEN", cls.chars_per_token)
        log_level = env.get("LLAMA_GATE_LOG_LEVEL", cls.log_level)
        http_log_level = env.get("LLAMA_GATE_HTTP_LOG_LEVEL", cls.http_log_level)
        log_health_checks = _parse_bool(env, "LLAMA_GATE_LOG_HEALTH_CHECKS", cls.log_health_checks)
        max_connections, _ = _parse_int(env, "LLAMA_GATE_MAX_CONNECTIONS", cls.max_connections)
        max_keepalive_connections, _ = _parse_int(
            env, "LLAMA_GATE_MAX_KEEPALIVE_CONNECTIONS", cls.max_keepalive_connections
        )
        gated_paths = (
            parse_gated_paths(env["LLAMA_GATE_GATED_PATHS"])
            if "LLAMA_GATE_GATED_PATHS" in env
            else cls.gated_paths
        )
        ema_seed, _ = _parse_float(env, "LLAMA_GATE_EMA_SEED", cls.ema_seed)
        ema_alpha, _ = _parse_float(env, "LLAMA_GATE_EMA_ALPHA", cls.ema_alpha)
        ema_min_duration, _ = _parse_float(
            env, "LLAMA_GATE_EMA_MIN_DURATION", cls.ema_min_duration
        )
        default_n_ctx, _ = _parse_int(env, "LLAMA_GATE_DEFAULT_N_CTX", cls.default_n_ctx)
        queue_poll_interval, _ = _parse_float(
            env, "LLAMA_GATE_QUEUE_POLL_INTERVAL", cls.queue_poll_interval
        )
        override_log_interval, _ = _parse_float(
            env, "LLAMA_GATE_OVERRIDE_LOG_INTERVAL", cls.override_log_interval
        )
        background_reserve_slots, _ = _parse_int(
            env, "LLAMA_GATE_BACKGROUND_RESERVE_SLOTS", cls.background_reserve_slots
        )

        return cls(
            upstream_url=upstream_url,
            host=host,
            port=port,
            token_budget=token_budget,
            min_concurrency=min_concurrency,
            max_concurrency=max_concurrency,
            itl_ceiling_s=itl_ceiling_s,
            fast_lane_max_tokens=fast_lane_max_tokens,
            fast_lane_enabled=fast_lane_enabled,
            fast_lane_max_concurrency=fast_lane_max_concurrency,
            max_background=max_background,
            background_queue_timeout=background_queue_timeout,
            peer_slots_url=peer_slots_url,
            peer_probe_interval_s=peer_probe_interval_s,
            peer_probe_timeout_s=peer_probe_timeout_s,
            deep_threshold=deep_threshold,
            deep_threshold_explicit=deep_explicit,
            deep_threshold_ratio=deep_threshold_ratio,
            max_parallel_small=max_parallel_small,
            max_small_explicit=max_small_explicit,
            queue_timeout=queue_timeout,
            watchdog_ttl=watchdog_ttl,
            reconcile_interval=reconcile_interval,
            connect_timeout=connect_timeout,
            read_timeout=read_timeout,
            probe_timeout=probe_timeout,
            discovery_timeout=discovery_timeout,
            retry_after_min=retry_after_min,
            retry_after_max=retry_after_max,
            retry_after_min_remaining=retry_after_min_remaining,
            chars_per_token=chars_per_token,
            log_level=log_level,
            http_log_level=http_log_level,
            log_health_checks=log_health_checks,
            max_connections=max_connections,
            max_keepalive_connections=max_keepalive_connections,
            gated_paths=gated_paths,
            ema_seed=ema_seed,
            ema_alpha=ema_alpha,
            ema_min_duration=ema_min_duration,
            default_n_ctx=default_n_ctx,
            queue_poll_interval=queue_poll_interval,
            override_log_interval=override_log_interval,
            background_reserve_slots=background_reserve_slots,
        )
