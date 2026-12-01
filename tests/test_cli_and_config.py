"""Unit tests for GateConfig loading/validation and CLI overrides."""

from __future__ import annotations

import contextlib
import io
import unittest

from llama_gate import __version__
from llama_gate.cli import apply_cli_overrides, build_parser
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


if __name__ == "__main__":
    unittest.main()
