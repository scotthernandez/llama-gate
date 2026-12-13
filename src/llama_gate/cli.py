"""Command-line entrypoint for llama-gate."""

from __future__ import annotations

import argparse
import logging
import os
from collections.abc import Sequence
from dataclasses import replace

from . import __version__
from .config import (
    VALID_LOG_LEVELS,
    GateConfig,
    parse_gated_paths,
    parse_optional_float,
    parse_optional_int,
    parse_optional_nonneg_float,
)


class HealthCheckAccessFilter(logging.Filter):
    """Suppress HTTP 200 ``GET /health`` entries from ``uvicorn.access`` logs."""

    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        if isinstance(args, tuple) and len(args) >= 5:
            method = str(args[1]).upper()
            raw_path = str(args[2]).split("?", 1)[0]
            try:
                status = int(args[4])
            except (TypeError, ValueError):
                status = 0
            return not (method == "GET" and raw_path == "/health" and status == 200)

        message = record.getMessage().rstrip()
        if (
            '"GET /health ' in message or '"GET /health?' in message
        ) and message.endswith(" 200"):
            return False
        return True


def build_parser() -> argparse.ArgumentParser:
    """Construct the CLI argument parser for llama-gate."""
    parser = argparse.ArgumentParser(
        prog="llama-gate",
        description=(
            "Token-budget dynamic admission controller and reverse proxy for llama.cpp "
            "(llama-server)."
        ),
    )
    parser.add_argument("--host", help="Bind address (env: LLAMA_GATE_HOST, default: 127.0.0.1)")
    parser.add_argument("--port", type=int, help="Listen port (env: LLAMA_GATE_PORT, default: 1233)")
    parser.add_argument(
        "--upstream-url",
        help="Upstream llama-server base URL (env: LLAMA_GATE_UPSTREAM_URL, default: http://127.0.0.1:1235)",
    )
    parser.add_argument(
        "--gated-paths",
        help="Comma-separated completion paths subject to admission control (env: LLAMA_GATE_GATED_PATHS)",
    )
    parser.add_argument(
        "--deep-threshold",
        type=int,
        help=(
            "Token threshold at or above which requests require solitary exclusive access "
            "(env: LLAMA_GATE_DEEP_THRESHOLD)"
        ),
    )
    parser.add_argument(
        "--deep-threshold-ratio",
        type=float,
        help=(
            "Context fraction used when auto-computing deep threshold from /slots n_ctx "
            "(env: LLAMA_GATE_DEEP_THRESHOLD_RATIO, default: 0.38)"
        ),
    )
    parser.add_argument(
        "--max-small",
        type=int,
        help=(
            "Maximum concurrent small requests (env: LLAMA_GATE_MAX_SMALL; otherwise auto-discovered "
            "from /slots)"
        ),
    )
    parser.add_argument(
        "--chars-per-token",
        type=float,
        help="Estimated characters per token heuristic (env: LLAMA_GATE_CHARS_PER_TOKEN, default: 3.3)",
    )
    parser.add_argument(
        "--queue-timeout",
        type=float,
        help="Seconds to wait in admission queue before returning HTTP 429 (env: LLAMA_GATE_QUEUE_TIMEOUT)",
    )
    parser.add_argument(
        "--watchdog-ttl",
        type=float,
        help="Lease TTL in seconds before watchdog reclamation (env: LLAMA_GATE_WATCHDOG_TTL)",
    )
    parser.add_argument(
        "--reconcile-interval",
        type=float,
        help="Background /slots reconciliation interval in seconds, 0 disables (env: LLAMA_GATE_RECONCILE_INTERVAL)",
    )
    parser.add_argument(
        "--connect-timeout",
        type=float,
        help="Upstream TCP connect timeout in seconds (env: LLAMA_GATE_CONNECT_TIMEOUT, default: 5.0)",
    )
    parser.add_argument(
        "--read-timeout",
        help="Upstream read timeout in seconds, or 0/none for unbounded (env: LLAMA_GATE_READ_TIMEOUT)",
    )
    parser.add_argument(
        "--probe-timeout",
        type=float,
        help="Timeout in seconds for /health, /metrics, and /slots probes (env: LLAMA_GATE_PROBE_TIMEOUT, default: 2.0)",
    )
    parser.add_argument(
        "--discovery-timeout",
        type=float,
        help="Timeout in seconds for startup/periodic /slots discovery (env: LLAMA_GATE_DISCOVERY_TIMEOUT, default: 3.0)",
    )
    parser.add_argument(
        "--retry-after-min",
        type=float,
        help="Minimum Retry-After header seconds on HTTP 429 (env: LLAMA_GATE_RETRY_AFTER_MIN, default: 5.0)",
    )
    parser.add_argument(
        "--retry-after-max",
        type=float,
        help="Maximum Retry-After header seconds on HTTP 429 (env: LLAMA_GATE_RETRY_AFTER_MAX, default: 60.0)",
    )
    parser.add_argument(
        "--max-background",
        help="Maximum concurrent background-priority requests, or 0/none for unbounded (env: LLAMA_GATE_MAX_BACKGROUND)",
    )
    parser.add_argument(
        "--background-reserve-slots",
        type=int,
        help="Interactive small slots reserved away from background traffic (env: LLAMA_GATE_BACKGROUND_RESERVE_SLOTS, default: 0)",
    )
    parser.add_argument(
        "--background-queue-timeout",
        help="Queue wait timeout in seconds for background-priority requests (0 for fail-fast 429; env: LLAMA_GATE_BACKGROUND_QUEUE_TIMEOUT)",
    )
    parser.add_argument(
        "--peer-slots-url",
        help="Optional peer llama-server /slots URL to pause background requests when peer GPU is busy (env: LLAMA_GATE_PEER_SLOTS_URL)",
    )
    parser.add_argument(
        "--override-log-interval",
        type=float,
        help="Seconds between periodic override audit logs, 0 disables (env: LLAMA_GATE_OVERRIDE_LOG_INTERVAL, default: 86400)",
    )
    parser.add_argument(
        "--log-level",
        choices=sorted(VALID_LOG_LEVELS),
        type=str.upper,
        help="Logging verbosity level (env: LLAMA_GATE_LOG_LEVEL, default: INFO)",
    )
    parser.add_argument(
        "--http-log-level",
        choices=sorted(VALID_LOG_LEVELS),
        type=str.upper,
        help="Log level for upstream httpx/httpcore clients (env: LLAMA_GATE_HTTP_LOG_LEVEL, default: WARNING)",
    )
    parser.add_argument(
        "--log-health-checks",
        action="store_true",
        default=None,
        help="Include HTTP 200 GET /health entries when --access-log is enabled (env: LLAMA_GATE_LOG_HEALTH_CHECKS)",
    )
    parser.add_argument(
        "--access-log",
        action="store_true",
        help="Enable uvicorn HTTP access logs (disabled by default)",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    return parser


def apply_cli_overrides(config: GateConfig, args: argparse.Namespace) -> GateConfig:
    """Return a validated GateConfig updated with explicit CLI flags."""
    updates: dict[str, object] = {}

    if args.host is not None:
        updates["host"] = args.host
    if args.port is not None:
        updates["port"] = args.port
    if args.upstream_url is not None:
        updates["upstream_url"] = args.upstream_url
    if args.gated_paths is not None:
        updates["gated_paths"] = parse_gated_paths(args.gated_paths)
    if args.deep_threshold is not None:
        updates["deep_threshold"] = args.deep_threshold
        updates["deep_threshold_explicit"] = True
    if args.deep_threshold_ratio is not None:
        updates["deep_threshold_ratio"] = args.deep_threshold_ratio
    if args.max_small is not None:
        updates["max_parallel_small"] = args.max_small
        updates["max_small_explicit"] = True
    if args.chars_per_token is not None:
        updates["chars_per_token"] = args.chars_per_token
    if args.queue_timeout is not None:
        updates["queue_timeout"] = args.queue_timeout
    if args.watchdog_ttl is not None:
        updates["watchdog_ttl"] = args.watchdog_ttl
    if args.reconcile_interval is not None:
        updates["reconcile_interval"] = args.reconcile_interval
    if args.connect_timeout is not None:
        updates["connect_timeout"] = args.connect_timeout
    if args.read_timeout is not None:
        updates["read_timeout"] = parse_optional_float(args.read_timeout, key="--read-timeout")
    if args.probe_timeout is not None:
        updates["probe_timeout"] = args.probe_timeout
    if args.discovery_timeout is not None:
        updates["discovery_timeout"] = args.discovery_timeout
    if args.retry_after_min is not None:
        updates["retry_after_min"] = args.retry_after_min
    if args.retry_after_max is not None:
        updates["retry_after_max"] = args.retry_after_max
    if args.override_log_interval is not None:
        updates["override_log_interval"] = args.override_log_interval
    if args.max_background is not None:
        updates["max_background"] = parse_optional_int(
            args.max_background, key="--max-background"
        )
    if args.background_reserve_slots is not None:
        updates["background_reserve_slots"] = args.background_reserve_slots
    if args.background_queue_timeout is not None:
        updates["background_queue_timeout"] = parse_optional_nonneg_float(
            args.background_queue_timeout, key="--background-queue-timeout"
        )
    if args.peer_slots_url is not None:
        updates["peer_slots_url"] = args.peer_slots_url
    if args.log_level is not None:
        updates["log_level"] = args.log_level
    if args.http_log_level is not None:
        updates["http_log_level"] = args.http_log_level
    if args.log_health_checks is not None:
        updates["log_health_checks"] = args.log_health_checks

    if not updates:
        return config
    return replace(config, **updates)


def configure_logging(
    level: str,
    *,
    http_log_level: str = "WARNING",
    log_health_checks: bool = False,
) -> None:
    """Configure standardized log formatting and quiet upstream/health-check noise."""
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    http_numeric_level = getattr(logging, http_log_level.upper(), logging.WARNING)

    logging.basicConfig(
        level=numeric_level,
        format="%(asctime)s [%(levelname)s] [llama-gate] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    logging.getLogger("llama-gate").setLevel(numeric_level)
    logging.getLogger("httpx").setLevel(http_numeric_level)
    logging.getLogger("httpcore").setLevel(http_numeric_level)

    access_logger = logging.getLogger("uvicorn.access")
    access_logger.filters[:] = [
        flt for flt in access_logger.filters if not isinstance(flt, HealthCheckAccessFilter)
    ]
    if not log_health_checks:
        access_logger.addFilter(HealthCheckAccessFilter())


def main(argv: Sequence[str] | None = None) -> int:
    """Parse configuration and start the llama-gate uvicorn server."""
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        base_config = GateConfig.from_env()
        config = apply_cli_overrides(base_config, args)
    except ValueError as exc:
        parser.error(str(exc))

    configure_logging(
        config.log_level,
        http_log_level=config.http_log_level,
        log_health_checks=config.log_health_checks,
    )

    # Basalt admission review fix #1: one consolidated WARNING for deprecated
    # env vars that are set in the environment but ignored under Basalt.
    config.log_deprecated_keys_warning(os.environ)

    import uvicorn

    from .proxy import create_app

    app = create_app(config)
    uvicorn.run(
        app,
        host=config.host,
        port=config.port,
        log_level=config.log_level.lower(),
        access_log=args.access_log,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
