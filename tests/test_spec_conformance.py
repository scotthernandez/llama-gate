"""Automated spec-to-code conformance and requirement traceability checks."""

from __future__ import annotations

import ast
import dataclasses
import re
import unittest
from pathlib import Path

from llama_gate.cli import build_parser
from llama_gate.config import DEFAULT_GATED_PATHS, RESERVED_PATHS, GateConfig
from llama_gate.gate import DynamicAdmissionGate
from llama_gate.metrics import render_gate_metrics

REPO_ROOT = Path(__file__).resolve().parent.parent
SPEC_PATH = REPO_ROOT / "docs" / "SPEC.md"
CONFIG_DOC_PATH = REPO_ROOT / "docs" / "configuration.md"
METRICS_DOC_PATH = REPO_ROOT / "docs" / "metrics.md"
CONFIG_SRC_PATH = REPO_ROOT / "src" / "llama_gate" / "config.py"
QUINT_SPEC_PATH = REPO_ROOT / "spec" / "admission_gate.qnt"
TESTS_DIR = REPO_ROOT / "tests"

# Maps every normative Requirement ID in docs/SPEC.md to concrete test coverage
SPEC_TRACEABILITY: dict[str, list[tuple[str, str, str]]] = {
    "LG-CFG-01": [("test_cli_and_config", "TestConfigAndCLI", "test_cli_overrides_precedence")],
    "LG-CFG-02": [
        ("test_cli_and_config", "TestConfigAndCLI", "test_validation_rejects_invalid_configs"),
        (
            "test_cli_and_config",
            "TestConfigAndCLI",
            "test_validation_rejects_invalid_extended_configs",
        ),
    ],
    "LG-CFG-03": [
        (
            "test_cli_and_config",
            "TestConfigAndCLI",
            "test_from_env_parses_values_and_explicit_flags",
        ),
        (
            "test_cli_and_config",
            "TestConfigAndCLI",
            "test_extended_cli_overrides_and_bool_preservation",
        ),
    ],
    "LG-TOK-01": [("test_tokens", "TestEstimatePromptTokens", "test_explicit_x_tokens_override")],
    "LG-TOK-02": [
        ("test_tokens", "TestEstimatePromptTokens", "test_chat_messages_string_and_multipart"),
        ("test_tokens", "TestEstimatePromptTokens", "test_chat_messages_tool_calls_and_tools_schema"),
        ("test_tokens", "TestEstimatePromptTokens", "test_anthropic_system_and_responses_input"),
    ],
    "LG-TOK-03": [
        (
            "test_tokens",
            "TestEstimatePromptTokens",
            "test_custom_chars_per_token_and_malformed_inputs",
        ),
        ("test_tokens", "TestEstimatePromptTokens", "test_invalid_x_tokens_ignored"),
    ],
    "LG-ADM-01": [("test_gate", "TestDynamicAdmissionGate", "test_small_request_concurrency")],
    "LG-ADM-02": [("test_gate", "TestDynamicAdmissionGate", "test_deep_request_solitary_isolation")],
    "LG-ADM-03": [
        ("test_gate", "TestDynamicAdmissionGate", "test_anti_starvation_queue_order"),
        (
            "test_stateful_properties",
            "TestStatefulGateProperties",
            "test_randomized_gate_schedules_preserve_invariants",
        ),
    ],
    "LG-ADM-04": [
        ("test_gate", "TestDynamicAdmissionGate", "test_queue_timeout_cleans_queue_and_wakes_next"),
        ("test_proxy", "TestLlamaGateProxy", "test_429_backpressure_with_retry_after"),
    ],
    "LG-ADM-05": [
        (
            "test_gate",
            "TestDynamicAdmissionGate",
            "test_cancellation_while_queued_unblocks_behind",
        )
    ],
    "LG-ADM-06": [
        (
            "test_gate",
            "TestDynamicAdmissionGate",
            "test_idempotent_release_and_duplicate_call_id_guard",
        ),
        (
            "test_gate",
            "TestDynamicAdmissionGate",
            "test_ema_and_dynamic_retry_after_with_fake_clock",
        ),
    ],
    "LG-ADM-07": [
        (
            "test_stateful_properties",
            "TestStatefulGateProperties",
            "test_topology_shrink_does_not_preempt_and_blocks_new_small",
        )
    ],
    "LG-ADM-08": [
        (
            "test_gate",
            "TestDynamicAdmissionGate",
            "test_background_priority_preemption_and_reservation",
        ),
        (
            "test_proxy",
            "TestLlamaGateProxy",
            "test_priority_and_queue_timeout_headers_and_body_stripped",
        ),
    ],
    "LG-STR-01": [
        ("test_proxy", "TestLlamaGateProxy", "test_custom_gated_paths"),
        ("test_proxy", "TestLlamaGateProxy", "test_passthrough_and_hop_by_hop_header_stripping"),
    ],
    "LG-STR-02": [
        ("test_proxy", "TestLlamaGateProxy", "test_passthrough_and_hop_by_hop_header_stripping")
    ],
    "LG-STR-03": [
        ("test_proxy", "TestLlamaGateProxy", "test_streaming_sse_and_slot_release"),
        (
            "test_proxy",
            "TestLlamaGateProxy",
            "test_streaming_upstream_error_status_propagated_and_slot_released",
        ),
    ],
    "LG-STR-04": [
        (
            "test_proxy",
            "TestLlamaGateProxy",
            "test_upstream_connect_error_returns_502_and_releases_slot",
        )
    ],
    "LG-OPS-01": [("test_gate", "TestDynamicAdmissionGate", "test_dynamic_discovery")],
    "LG-OPS-02": [
        ("test_gate", "TestDynamicAdmissionGate", "test_explicit_thresholds_preserved_on_discovery"),
        (
            "test_gate",
            "TestDynamicAdmissionGate",
            "test_discovery_override_audit_startup_daily_and_change",
        ),
    ],
    "LG-OPS-03": [("test_gate", "TestDynamicAdmissionGate", "test_watchdog_reclaim_stale_leases")],
    "LG-OPS-04": [
        ("test_gate", "TestDynamicAdmissionGate", "test_physical_slots_reconciliation"),
        (
            "test_gate",
            "TestDynamicAdmissionGate",
            "test_reconciliation_preserves_tracked_in_flight_leases",
        ),
    ],
    "LG-OPS-05": [
        (
            "test_gate",
            "TestDynamicAdmissionGate",
            "test_peer_slots_contention_sensor_blocks_background_only",
        )
    ],
    "LG-OBS-01": [
        ("test_proxy", "TestLlamaGateProxy", "test_health_endpoint_states"),
        (
            "test_proxy",
            "TestLlamaGateProxy",
            "test_health_includes_discovery_overrides_and_logs_transitions_only",
        ),
    ],
    "LG-OBS-02": [("test_proxy", "TestLlamaGateProxy", "test_metrics_merged_and_fail_open")],
    "LG-OBS-03": [
        ("test_cli_and_config", "TestConfigAndCLI", "test_configure_logging_and_health_access_filter")
    ],
}


def _collect_test_methods() -> set[tuple[str, str, str]]:
    discovered: set[tuple[str, str, str]] = set()
    for test_file in sorted(TESTS_DIR.glob("test_*.py")):
        module_name = test_file.stem
        tree = ast.parse(test_file.read_text(encoding="utf-8"), filename=str(test_file))
        for node in tree.body:
            if isinstance(node, ast.ClassDef):
                for item in node.body:
                    if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                        if item.name.startswith("test_"):
                            discovered.add((module_name, node.name, item.name))
    return discovered


class TestSpecConformance(unittest.TestCase):
    def test_all_gate_config_fields_documented_in_spec(self) -> None:
        spec_text = SPEC_PATH.read_text(encoding="utf-8")
        for field in dataclasses.fields(GateConfig):
            with self.subTest(field=field.name):
                self.assertIn(
                    f"`{field.name}`",
                    spec_text,
                    f"GateConfig.{field.name} is missing from docs/SPEC.md",
                )

    def test_all_env_vars_documented_in_spec_and_config_docs(self) -> None:
        config_src = CONFIG_SRC_PATH.read_text(encoding="utf-8")
        env_vars = sorted(set(re.findall(r"LLAMA_GATE_[A-Z0-9_]+", config_src)))
        self.assertGreater(len(env_vars), 15)

        spec_text = SPEC_PATH.read_text(encoding="utf-8")
        config_doc_text = CONFIG_DOC_PATH.read_text(encoding="utf-8")

        for env_var in env_vars:
            with self.subTest(env_var=env_var):
                self.assertIn(env_var, spec_text, f"{env_var} missing from docs/SPEC.md")
                self.assertIn(
                    env_var,
                    config_doc_text,
                    f"{env_var} missing from docs/configuration.md",
                )

    def test_all_cli_flags_documented_in_spec_and_config_docs(self) -> None:
        parser = build_parser()
        cli_flags = sorted(
            opt
            for action in parser._actions
            for opt in action.option_strings
            if opt.startswith("--") and opt not in {"--help", "--version"}
        )
        self.assertGreater(len(cli_flags), 15)

        spec_text = SPEC_PATH.read_text(encoding="utf-8")
        config_doc_text = CONFIG_DOC_PATH.read_text(encoding="utf-8")

        for flag in cli_flags:
            with self.subTest(flag=flag):
                self.assertIn(f"`{flag}`", spec_text, f"CLI flag {flag} missing from docs/SPEC.md")
                self.assertIn(
                    f"`{flag}`",
                    config_doc_text,
                    f"CLI flag {flag} missing from docs/configuration.md",
                )

    def test_all_prometheus_metrics_documented_in_spec_and_metrics_docs(self) -> None:
        rendered = render_gate_metrics(DynamicAdmissionGate())
        metric_names: set[str] = set()
        for line in rendered.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            match = re.match(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{|\s)", stripped)
            self.assertIsNotNone(match, f"Unexpected Prometheus line: {line!r}")
            assert match is not None
            metric_names.add(match.group(1))

        spec_text = SPEC_PATH.read_text(encoding="utf-8")
        metrics_doc_text = METRICS_DOC_PATH.read_text(encoding="utf-8")

        for name in sorted(metric_names):
            with self.subTest(metric=name):
                self.assertIn(f"`{name}`", spec_text, f"Metric {name} missing from docs/SPEC.md")
                self.assertIn(
                    f"`{name}`",
                    metrics_doc_text,
                    f"Metric {name} missing from docs/metrics.md",
                )

    def test_default_gated_and_reserved_paths_documented_in_spec(self) -> None:
        spec_text = SPEC_PATH.read_text(encoding="utf-8")
        for path in (*DEFAULT_GATED_PATHS, *RESERVED_PATHS):
            with self.subTest(path=path):
                self.assertIn(path, spec_text, f"Path {path} missing from docs/SPEC.md")

    def test_spec_requirement_ids_unique_and_traced_to_tests(self) -> None:
        spec_text = SPEC_PATH.read_text(encoding="utf-8")
        declared_ids = re.findall(r"\*\*`(LG-[A-Z]+-\d+)`", spec_text)
        self.assertEqual(
            len(declared_ids),
            len(set(declared_ids)),
            f"Duplicate Requirement IDs declared in docs/SPEC.md: {declared_ids}",
        )
        self.assertEqual(
            set(declared_ids),
            set(SPEC_TRACEABILITY.keys()),
            "Mismatch between declared Requirement IDs in docs/SPEC.md and SPEC_TRACEABILITY",
        )

        available_tests = _collect_test_methods()
        for req_id, targets in SPEC_TRACEABILITY.items():
            self.assertGreater(len(targets), 0, f"{req_id} has no mapped tests")
            for target in targets:
                with self.subTest(req_id=req_id, target=target):
                    self.assertIn(
                        target,
                        available_tests,
                        f"Traceability target {target} for {req_id} does not exist in tests/",
                    )

    def test_quint_spec_declares_core_invariants(self) -> None:
        self.assertTrue(QUINT_SPEC_PATH.is_file(), "spec/admission_gate.qnt is missing")
        quint_text = QUINT_SPEC_PATH.read_text(encoding="utf-8")
        for symbol in (
            "module admission_gate",
            "mutualExclusionInv",
            "nonNegativeCountersInv",
            "leaseConservationInv",
            "queueDisjointnessInv",
            "noStarvationBypassInv",
            "progressEnabledInv",
            "safetyInv",
        ):
            with self.subTest(symbol=symbol):
                self.assertIn(symbol, quint_text)


if __name__ == "__main__":
    unittest.main()
