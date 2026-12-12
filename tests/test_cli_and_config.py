"""Unit tests for GateConfig loading/validation and CLI overrides."""

from __future__ import annotations

import contextlib
import io
import logging
import unittest

from llama_gate import __version__
from llama_gate.cli import (
    HealthCheckAccessFilter,
    apply_cli_overrides,
    build_parser,
    configure_logging,
)
from llama_gate.config import GateConfig


class TestConfigAndCLI(unittest.TestCase):
    def test_from_env_defaults(self) -> None:
        cfg = GateConfig.from_env({})
        self.assertEqual(cfg.upstream_url, "http://127.0.0.1:1235")
        self.assertEqual(cfg.host, "127.0.0.1")
        self.assertEqual(cfg.port, 1233)
        self.assertEqual(cfg.deep_threshold, 50_000)
        self.assertFalse(cfg.deep_threshold_explicit)
        self.assertFalse(cfg.max_small_explicit)

    def test_basalt_admission_defaults(self) -> None:
        cfg = GateConfig.from_env({})
        self.assertEqual(cfg.token_budget, 160_000)
        self.assertEqual(cfg.min_concurrency, 1)
        self.assertEqual(cfg.max_concurrency, 4)
        self.assertEqual(cfg.itl_ceiling_s, 0.035)
        self.assertEqual(cfg.fast_lane_max_tokens, 8_000)
        self.assertEqual(cfg.upstream_url, "http://127.0.0.1:1235")

    def test_basalt_admission_env_parsing(self) -> None:
        cfg = GateConfig.from_env(
            {
                "LLAMA_GATE_TOKEN_BUDGET": "120000",
                "LLAMA_GATE_MIN_CONCURRENCY": "2",
                "LLAMA_GATE_MAX_CONCURRENCY": "8",
                "LLAMA_GATE_ITL_CEILING_S": "0.05",
                "LLAMA_GATE_FAST_LANE_MAX_TOKENS": "4096",
            }
        )
        self.assertEqual(cfg.token_budget, 120_000)
        self.assertEqual(cfg.min_concurrency, 2)
        self.assertEqual(cfg.max_concurrency, 8)
        self.assertEqual(cfg.itl_ceiling_s, 0.05)
        self.assertEqual(cfg.fast_lane_max_tokens, 4_096)

    def test_basalt_admission_validation(self) -> None:
        with self.assertRaisesRegex(ValueError, "token_budget"):
            GateConfig(token_budget=0)
        with self.assertRaisesRegex(ValueError, "min_concurrency"):
            GateConfig(min_concurrency=0)
        with self.assertRaisesRegex(ValueError, "max_concurrency"):
            GateConfig(max_concurrency=0)
        with self.assertRaisesRegex(ValueError, "min_concurrency"):
            GateConfig(min_concurrency=5, max_concurrency=4)
        with self.assertRaisesRegex(ValueError, "itl_ceiling_s"):
            GateConfig(itl_ceiling_s=0.0)
        with self.assertRaisesRegex(ValueError, "fast_lane_max_tokens"):
            GateConfig(fast_lane_max_tokens=-1)
        with self.assertRaisesRegex(ValueError, "LLAMA_GATE_TOKEN_BUDGET"):
            GateConfig.from_env({"LLAMA_GATE_TOKEN_BUDGET": "abc"})
        with self.assertRaisesRegex(ValueError, "LLAMA_GATE_ITL_CEILING_S"):
            GateConfig.from_env({"LLAMA_GATE_ITL_CEILING_S": "fast"})

    def test_from_env_parses_values_and_explicit_flags(self) -> None:
        cfg = GateConfig.from_env(
            {
                "LLAMA_GATE_UPSTREAM_URL": "https://llama.internal:8443/",
                "LLAMA_GATE_HOST": "0.0.0.0",
                "LLAMA_GATE_PORT": "1234",
                "LLAMA_GATE_DEEP_THRESHOLD": "70000",
                "LLAMA_GATE_MAX_SMALL": "4",
                "LLAMA_GATE_QUEUE_TIMEOUT": "30.5",
                "LLAMA_GATE_WATCHDOG_TTL": "180",
                "LLAMA_GATE_RECONCILE_INTERVAL": "0",
                "LLAMA_GATE_LOG_LEVEL": "debug",
            }
        )
        self.assertEqual(cfg.upstream_url, "https://llama.internal:8443")
        self.assertEqual(cfg.host, "0.0.0.0")
        self.assertEqual(cfg.port, 1234)
        self.assertEqual(cfg.deep_threshold, 70_000)
        self.assertTrue(cfg.deep_threshold_explicit)
        self.assertEqual(cfg.max_parallel_small, 4)
        self.assertTrue(cfg.max_small_explicit)
        self.assertEqual(cfg.queue_timeout, 30.5)
        self.assertEqual(cfg.watchdog_ttl, 180.0)
        self.assertEqual(cfg.reconcile_interval, 0.0)
        self.assertEqual(cfg.log_level, "DEBUG")

    def test_invalid_env_values_raise_value_error(self) -> None:
        with self.assertRaisesRegex(ValueError, "LLAMA_GATE_PORT"):
            GateConfig.from_env({"LLAMA_GATE_PORT": "not-a-number"})

        with self.assertRaisesRegex(ValueError, "LLAMA_GATE_QUEUE_TIMEOUT"):
            GateConfig.from_env({"LLAMA_GATE_QUEUE_TIMEOUT": "abc"})

    def test_validation_rejects_invalid_configs(self) -> None:
        bad_kwargs_list = [
            {"upstream_url": "ftp://localhost:1235"},
            {"upstream_url": "http://"},
            {"host": "   "},
            {"port": 0},
            {"port": 70000},
            {"deep_threshold": 0},
            {"deep_threshold_ratio": 1.5},
            {"max_parallel_small": 0},
            {"queue_timeout": -1.0},
            {"watchdog_ttl": 0.0},
            {"reconcile_interval": -0.5},
            {"retry_after_min": 30.0, "retry_after_max": 10.0},
            {"chars_per_token": 0.0},
            {"log_level": "VERBOSE"},
        ]
        for kwargs in bad_kwargs_list:
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValueError):
                    GateConfig(**kwargs)

    def test_cli_overrides_precedence(self) -> None:
        env_cfg = GateConfig.from_env(
            {
                "LLAMA_GATE_PORT": "1233",
                "LLAMA_GATE_HOST": "127.0.0.1",
            }
        )
        parser = build_parser()
        args = parser.parse_args(
            [
                "--host",
                "0.0.0.0",
                "--port",
                "9000",
                "--deep-threshold",
                "65000",
                "--max-small",
                "4",
                "--log-level",
                "warning",
            ]
        )
        final_cfg = apply_cli_overrides(env_cfg, args)
        self.assertEqual(final_cfg.host, "0.0.0.0")
        self.assertEqual(final_cfg.port, 9000)
        self.assertEqual(final_cfg.deep_threshold, 65000)
        self.assertTrue(final_cfg.deep_threshold_explicit)
        self.assertEqual(final_cfg.max_parallel_small, 4)
        self.assertTrue(final_cfg.max_small_explicit)
        self.assertEqual(final_cfg.log_level, "WARNING")

    def test_cli_version_flag(self) -> None:
        parser = build_parser()
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            with self.assertRaises(SystemExit) as ctx:
                parser.parse_args(["--version"])
        self.assertEqual(ctx.exception.code, 0)
        self.assertIn(__version__, stdout.getvalue())

    def test_from_env_parses_extended_config_fields(self) -> None:
        cfg = GateConfig.from_env(
            {
                "LLAMA_GATE_GATED_PATHS": " /v1/chat/completions , /custom/infer , /v1/chat/completions ",
                "LLAMA_GATE_EMA_SEED": "12.5",
                "LLAMA_GATE_EMA_ALPHA": "0.25",
                "LLAMA_GATE_EMA_MIN_DURATION": "1.0",
                "LLAMA_GATE_RETRY_AFTER_MIN_REMAINING": "3.0",
                "LLAMA_GATE_PROBE_TIMEOUT": "4.5",
                "LLAMA_GATE_DISCOVERY_TIMEOUT": "6.0",
                "LLAMA_GATE_READ_TIMEOUT": "0",
                "LLAMA_GATE_DEFAULT_N_CTX": "65536",
                "LLAMA_GATE_QUEUE_POLL_INTERVAL": "0.5",
                "LLAMA_GATE_OVERRIDE_LOG_INTERVAL": "3600",
                "LLAMA_GATE_HTTP_LOG_LEVEL": "error",
                "LLAMA_GATE_LOG_HEALTH_CHECKS": "true",
            }
        )
        self.assertEqual(cfg.gated_paths, ("/v1/chat/completions", "/custom/infer"))
        self.assertEqual(cfg.ema_seed, 12.5)
        self.assertEqual(cfg.ema_alpha, 0.25)
        self.assertEqual(cfg.ema_min_duration, 1.0)
        self.assertEqual(cfg.retry_after_min_remaining, 3.0)
        self.assertEqual(cfg.probe_timeout, 4.5)
        self.assertEqual(cfg.discovery_timeout, 6.0)
        self.assertIsNone(cfg.read_timeout)
        self.assertEqual(cfg.default_n_ctx, 65536)
        self.assertEqual(cfg.queue_poll_interval, 0.5)
        self.assertEqual(cfg.override_log_interval, 3600.0)
        self.assertEqual(cfg.http_log_level, "ERROR")
        self.assertTrue(cfg.log_health_checks)

        cfg_bounded_read = GateConfig.from_env({"LLAMA_GATE_READ_TIMEOUT": "45.5"})
        self.assertEqual(cfg_bounded_read.read_timeout, 45.5)

        cfg_none_read = GateConfig.from_env({"LLAMA_GATE_READ_TIMEOUT": "none"})
        self.assertIsNone(cfg_none_read.read_timeout)

    def test_validation_rejects_invalid_extended_configs(self) -> None:
        bad_kwargs_list = [
            {"gated_paths": ()},
            {"gated_paths": ("v1/chat/completions",)},
            {"gated_paths": ("/bad path",)},
            {"gated_paths": ("/health",)},
            {"gated_paths": ("/metrics",)},
            {"gated_paths": ("/slots",)},
            {"ema_seed": 0.0},
            {"ema_alpha": 0.0},
            {"ema_alpha": 1.5},
            {"ema_min_duration": 0.0},
            {"retry_after_min_remaining": -0.1},
            {"probe_timeout": 0.0},
            {"discovery_timeout": -1.0},
            {"read_timeout": -5.0},
            {"default_n_ctx": 0},
            {"queue_poll_interval": 0.0},
            {"override_log_interval": -1.0},
            {"http_log_level": "TRACE"},
        ]
        for kwargs in bad_kwargs_list:
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValueError):
                    GateConfig(**kwargs)

        with self.assertRaisesRegex(ValueError, "LLAMA_GATE_LOG_HEALTH_CHECKS"):
            GateConfig.from_env({"LLAMA_GATE_LOG_HEALTH_CHECKS": "maybe"})

        with self.assertRaisesRegex(ValueError, "gated_paths"):
            GateConfig.from_env({"LLAMA_GATE_GATED_PATHS": " , "})

    def test_extended_cli_overrides_and_bool_preservation(self) -> None:
        env_cfg = GateConfig.from_env({"LLAMA_GATE_LOG_HEALTH_CHECKS": "true"})
        parser = build_parser()

        # Omitting --log-health-checks must preserve env True
        args_default = parser.parse_args(
            [
                "--gated-paths",
                "/v1/chat/completions,/v1/messages",
                "--chars-per-token",
                "4.0",
                "--connect-timeout",
                "2.5",
                "--read-timeout",
                "120",
                "--probe-timeout",
                "1.5",
                "--discovery-timeout",
                "4.0",
                "--retry-after-min",
                "3.0",
                "--retry-after-max",
                "45.0",
                "--override-log-interval",
                "0",
                "--http-log-level",
                "debug",
            ]
        )
        final_cfg = apply_cli_overrides(env_cfg, args_default)
        self.assertEqual(final_cfg.gated_paths, ("/v1/chat/completions", "/v1/messages"))
        self.assertEqual(final_cfg.chars_per_token, 4.0)
        self.assertEqual(final_cfg.connect_timeout, 2.5)
        self.assertEqual(final_cfg.read_timeout, 120.0)
        self.assertEqual(final_cfg.probe_timeout, 1.5)
        self.assertEqual(final_cfg.discovery_timeout, 4.0)
        self.assertEqual(final_cfg.retry_after_min, 3.0)
        self.assertEqual(final_cfg.retry_after_max, 45.0)
        self.assertEqual(final_cfg.override_log_interval, 0.0)
        self.assertEqual(final_cfg.http_log_level, "DEBUG")
        self.assertTrue(final_cfg.log_health_checks)

        args_unbounded = parser.parse_args(["--read-timeout", "none", "--log-health-checks"])
        cfg_unbounded = apply_cli_overrides(GateConfig.from_env({}), args_unbounded)
        self.assertIsNone(cfg_unbounded.read_timeout)
        self.assertTrue(cfg_unbounded.log_health_checks)

    def test_configure_logging_and_health_access_filter(self) -> None:
        configure_logging("INFO", http_log_level="WARNING", log_health_checks=False)
        self.assertEqual(logging.getLogger("httpx").level, logging.WARNING)
        self.assertEqual(logging.getLogger("httpcore").level, logging.WARNING)

        access_logger = logging.getLogger("uvicorn.access")
        filters = [f for f in access_logger.filters if isinstance(f, HealthCheckAccessFilter)]
        self.assertEqual(len(filters), 1)
        flt = filters[0]

        rec_health_200 = logging.LogRecord(
            "uvicorn.access",
            logging.INFO,
            "",
            0,
            '%s - "%s %s HTTP/%s" %d',
            ("127.0.0.1:12345", "GET", "/health", "1.1", 200),
            None,
        )
        rec_health_503 = logging.LogRecord(
            "uvicorn.access",
            logging.INFO,
            "",
            0,
            '%s - "%s %s HTTP/%s" %d',
            ("127.0.0.1:12345", "GET", "/health", "1.1", 503),
            None,
        )
        rec_chat_200 = logging.LogRecord(
            "uvicorn.access",
            logging.INFO,
            "",
            0,
            '%s - "%s %s HTTP/%s" %d',
            ("127.0.0.1:12345", "POST", "/v1/chat/completions", "1.1", 200),
            None,
        )
        self.assertFalse(flt.filter(rec_health_200))
        self.assertTrue(flt.filter(rec_health_503))
        self.assertTrue(flt.filter(rec_chat_200))

        # Reconfiguring with log_health_checks=True removes the filter cleanly
        configure_logging("INFO", http_log_level="INFO", log_health_checks=True)
        self.assertEqual(logging.getLogger("httpx").level, logging.INFO)
        self.assertFalse(
            any(isinstance(f, HealthCheckAccessFilter) for f in access_logger.filters)
        )

    def test_background_and_peer_slots_config_env_cli_and_validation(self) -> None:
        cfg_env = GateConfig.from_env(
            {
                "LLAMA_GATE_MAX_BACKGROUND": "1",
                "LLAMA_GATE_BACKGROUND_RESERVE_SLOTS": "2",
                "LLAMA_GATE_BACKGROUND_QUEUE_TIMEOUT": "0.0",
                "LLAMA_GATE_PEER_SLOTS_URL": "http://127.0.0.1:1235/slots",
            }
        )
        self.assertEqual(cfg_env.max_background, 1)
        self.assertEqual(cfg_env.background_reserve_slots, 2)
        self.assertEqual(cfg_env.background_queue_timeout, 0.0)
        self.assertEqual(cfg_env.peer_slots_url, "http://127.0.0.1:1235/slots")

        cfg_none = GateConfig.from_env(
            {
                "LLAMA_GATE_MAX_BACKGROUND": "0",
                "LLAMA_GATE_BACKGROUND_QUEUE_TIMEOUT": "none",
                "LLAMA_GATE_PEER_SLOTS_URL": "null",
            }
        )
        self.assertIsNone(cfg_none.max_background)
        self.assertIsNone(cfg_none.background_queue_timeout)
        self.assertIsNone(cfg_none.peer_slots_url)

        parser = build_parser()
        args = parser.parse_args(
            [
                "--max-background",
                "none",
                "--background-reserve-slots",
                "3",
                "--background-queue-timeout",
                "12.5",
                "--peer-slots-url",
                "https://gpu-peer.local:1235/slots",
            ]
        )
        cli_cfg = apply_cli_overrides(cfg_env, args)
        self.assertIsNone(cli_cfg.max_background)
        self.assertEqual(cli_cfg.background_reserve_slots, 3)
        self.assertEqual(cli_cfg.background_queue_timeout, 12.5)
        self.assertEqual(cli_cfg.peer_slots_url, "https://gpu-peer.local:1235/slots")

        for bad in (
            {"max_background": 0},
            {"max_background": -2},
            {"background_reserve_slots": -1},
            {"background_queue_timeout": -0.1},
            {"peer_slots_url": "ftp://127.0.0.1:1235/slots"},
            {"peer_slots_url": "http://"},
        ):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    GateConfig(**bad)


if __name__ == "__main__":
    unittest.main()
