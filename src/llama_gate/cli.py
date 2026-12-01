"""Command-line entrypoint for llama-gate."""

from __future__ import annotations

import argparse
import logging
from collections.abc import Sequence
from dataclasses import replace

from . import __version__
from .config import VALID_LOG_LEVELS, GateConfig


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
        "--log-level",
        choices=sorted(VALID_LOG_LEVELS),
        type=str.upper,
        help="Logging verbosity level (env: LLAMA_GATE_LOG_LEVEL, default: INFO)",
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
    if args.deep_threshold is not None:
        updates["deep_threshold"] = args.deep_threshold
        updates["deep_threshold_explicit"] = True
    if args.deep_threshold_ratio is not None:
        updates["deep_threshold_ratio"] = args.deep_threshold_ratio
    if args.max_small is not None:
        updates["max_parallel_small"] = args.max_small
        updates["max_small_explicit"] = True
    if args.queue_timeout is not None:
        updates["queue_timeout"] = args.queue_timeout
    if args.watchdog_ttl is not None:
        updates["watchdog_ttl"] = args.watchdog_ttl
    if args.reconcile_interval is not None:
        updates["reconcile_interval"] = args.reconcile_interval
    if args.log_level is not None:
        updates["log_level"] = args.log_level

    if not updates:
        return config
    return replace(config, **updates)


def configure_logging(level: str) -> None:
    """Configure standardized log formatting for llama-gate."""
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    logging.basicConfig(
        level=numeric_level,
        format="%(asctime)s [%(levelname)s] [llama-gate] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    logging.getLogger("llama-gate").setLevel(numeric_level)


def main(argv: Sequence[str] | None = None) -> int:
    """Parse configuration and start the llama-gate uvicorn server."""
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        base_config = GateConfig.from_env()
        config = apply_cli_overrides(base_config, args)
    except ValueError as exc:
        parser.error(str(exc))

    configure_logging(config.log_level)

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
