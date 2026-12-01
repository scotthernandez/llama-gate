"""Unit tests for prompt token estimation heuristics."""

from __future__ import annotations

import unittest

from llama_gate.tokens import estimate_prompt_tokens


class TestEstimatePromptTokens(unittest.TestCase):
    def test_explicit_x_tokens_override(self) -> None:
        self.assertEqual(estimate_prompt_tokens({"x_tokens": 12345, "prompt": "tiny"}), 12345)
        self.assertEqual(estimate_prompt_tokens({"x_tokens": 0, "prompt": "ignored"}), 0)

    def test_invalid_x_tokens_ignored(self) -> None:
        body_bool = {"x_tokens": True, "prompt": "a" * 33}
        body_neg = {"x_tokens": -5, "prompt": "a" * 33}
        body_str = {"x_tokens": "999", "prompt": "a" * 33}
        self.assertEqual(estimate_prompt_tokens(body_bool), 10)
        self.assertEqual(estimate_prompt_tokens(body_neg), 10)
        self.assertEqual(estimate_prompt_tokens(body_str), 10)

    def test_chat_messages_string_and_multipart(self) -> None:
        body = {
            "messages": [
                {"role": "system", "content": "a" * 33},
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": "b" * 33},
                        {"type": "image_url", "image_url": {"url": "https://example.com/img.png"}},
                        {"type": "input_text", "input_text": "c" * 33},
                    ],
                },
            ]
        }
        self.assertEqual(estimate_prompt_tokens(body), 30)

    def test_chat_messages_tool_calls_and_tools_schema(self) -> None:
        body = {
            "messages": [
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{"id": "call_1", "function": {"name": "ping", "arguments": "{}"}}],
                }
            ],
            "tools": [{"type": "function", "function": {"name": "ping", "parameters": {}}}],
        }
        estimated = estimate_prompt_tokens(body)
        self.assertGreater(estimated, 20)

        empty_tools_body = {"messages": [{"role": "user", "content": "a" * 33}], "tools": []}
        self.assertEqual(estimate_prompt_tokens(empty_tools_body), 10)

    def test_anthropic_system_and_responses_input(self) -> None:
        anthropic_body = {
            "system": [{"type": "text", "text": "s" * 33}],
            "messages": [{"role": "user", "content": "u" * 33}],
        }
        self.assertEqual(estimate_prompt_tokens(anthropic_body), 20)

        responses_body = {
            "input": [
                {"role": "user", "content": [{"type": "input_text", "text": "r" * 66}]},
            ]
        }
        self.assertEqual(estimate_prompt_tokens(responses_body), 20)

    def test_raw_prompt_string_and_list(self) -> None:
        self.assertEqual(estimate_prompt_tokens({"prompt": "x" * 66}), 20)
        self.assertEqual(estimate_prompt_tokens({"prompt": ["x" * 33, "y" * 33]}), 20)

    def test_custom_chars_per_token_and_malformed_inputs(self) -> None:
        self.assertEqual(estimate_prompt_tokens({"prompt": "x" * 40}, chars_per_token=4.0), 10)
        self.assertEqual(estimate_prompt_tokens({}), 0)
        self.assertEqual(estimate_prompt_tokens({"messages": "not-a-list"}), 0)
        with self.assertRaises(ValueError):
            estimate_prompt_tokens({"prompt": "hi"}, chars_per_token=0)


if __name__ == "__main__":
    unittest.main()
