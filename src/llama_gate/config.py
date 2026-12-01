"""Configuration loading and validation for llama-gate."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from urllib.parse import urlparse

VALID_LOG_LEVELS = frozenset({"CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"})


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


@dataclass
class GateConfig:
    """Runtime configuration for the llama-gate admission controller and proxy."""

    upstream_url: str = "http://127.0.0.1:1235"
    host: str = "127.0.0.1"
    port: int = 1233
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

        if self.retry_after_min <= 0:
            raise ValueError(f"retry_after_min must be > 0, got {self.retry_after_min}")

        if self.retry_after_max < self.retry_after_min:
            raise ValueError(
                f"retry_after_max ({self.retry_after_max}) must be >= retry_after_min ({self.retry_after_min})"
            )

        if self.chars_per_token <= 0:
            raise ValueError(f"chars_per_token must be > 0, got {self.chars_per_token}")

        if self.max_connections <= 0:
            raise ValueError(f"max_connections must be > 0, got {self.max_connections}")

        if self.max_keepalive_connections < 0:
            raise ValueError(
                f"max_keepalive_connections must be >= 0, got {self.max_keepalive_connections}"
            )

        normalized_level = self.log_level.strip().upper()
        if normalized_level not in VALID_LOG_LEVELS:
            raise ValueError(
                f"log_level must be one of {sorted(VALID_LOG_LEVELS)}, got {self.log_level!r}"
            )
        self.log_level = normalized_level

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> GateConfig:
        """Build a validated GateConfig from environment variables."""
        env = os.environ if environ is None else environ

        upstream_url = env.get("LLAMA_GATE_UPSTREAM_URL", cls.upstream_url)
        host = env.get("LLAMA_GATE_HOST", cls.host)
        port, _ = _parse_int(env, "LLAMA_GATE_PORT", cls.port)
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
        retry_after_min, _ = _parse_float(env, "LLAMA_GATE_RETRY_AFTER_MIN", cls.retry_after_min)
        retry_after_max, _ = _parse_float(env, "LLAMA_GATE_RETRY_AFTER_MAX", cls.retry_after_max)
        chars_per_token, _ = _parse_float(env, "LLAMA_GATE_CHARS_PER_TOKEN", cls.chars_per_token)
        log_level = env.get("LLAMA_GATE_LOG_LEVEL", cls.log_level)
        max_connections, _ = _parse_int(env, "LLAMA_GATE_MAX_CONNECTIONS", cls.max_connections)
        max_keepalive_connections, _ = _parse_int(
            env, "LLAMA_GATE_MAX_KEEPALIVE_CONNECTIONS", cls.max_keepalive_connections
        )

        return cls(
            upstream_url=upstream_url,
            host=host,
            port=port,
            deep_threshold=deep_threshold,
            deep_threshold_explicit=deep_explicit,
            deep_threshold_ratio=deep_threshold_ratio,
            max_parallel_small=max_parallel_small,
            max_small_explicit=max_small_explicit,
            queue_timeout=queue_timeout,
            watchdog_ttl=watchdog_ttl,
            reconcile_interval=reconcile_interval,
            connect_timeout=connect_timeout,
            retry_after_min=retry_after_min,
            retry_after_max=retry_after_max,
            chars_per_token=chars_per_token,
            log_level=log_level,
            max_connections=max_connections,
            max_keepalive_connections=max_keepalive_connections,
        )
