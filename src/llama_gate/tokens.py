"""Fast, non-blocking prompt token estimation heuristics."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

_MAX_TRAVERSAL_DEPTH = 8


def _serialized_len(obj: Any) -> int:
    """Return compact JSON character length for structured fields such as tool schemas."""
    try:
        return len(json.dumps(obj, separators=(",", ":"), ensure_ascii=False, default=str))
    except Exception:
        return 0


def _count_text_blocks(value: Any, *, depth: int = 0) -> int:
    """Recursively count text characters in string or multipart content payloads."""
    if depth > _MAX_TRAVERSAL_DEPTH or value is None:
        return 0
    if isinstance(value, str):
        return len(value)
    if isinstance(value, list):
        return sum(_count_text_blocks(item, depth=depth + 1) for item in value)
    if isinstance(value, Mapping):
        total = 0
        text = value.get("text")
        if isinstance(text, str):
            total += len(text)
        input_text = value.get("input_text")
        if isinstance(input_text, str):
            total += len(input_text)
        if "content" in value:
            total += _count_text_blocks(value.get("content"), depth=depth + 1)
        return total
    return 0


def estimate_prompt_tokens(
    body: Mapping[str, Any],
    *,
    chars_per_token: float = 3.3,
) -> int:
    """Estimate prompt token count from an inference request JSON body.

    Respects an explicit non-negative integer ``x_tokens`` hint when supplied.
    Otherwise sums character lengths across chat ``messages`` (including multipart
    text and ``tool_calls``), Anthropic ``system`` prompts, ``tools`` schemas,
    legacy ``prompt`` fields, and OpenAI Responses ``input`` payloads, dividing by
    ``chars_per_token`` (default ``3.3``).
    """
    if chars_per_token <= 0:
        raise ValueError(f"chars_per_token must be > 0, got {chars_per_token}")

    if not isinstance(body, Mapping):
        return 0

    explicit_tokens = body.get("x_tokens")
    if (
        isinstance(explicit_tokens, int)
        and not isinstance(explicit_tokens, bool)
        and explicit_tokens >= 0
    ):
        return explicit_tokens

    total_chars = 0

    # Chat completions format (OpenAI / Anthropic messages)
    messages = body.get("messages")
    if isinstance(messages, list):
        for msg in messages:
            if isinstance(msg, Mapping):
                total_chars += _count_text_blocks(msg.get("content"))
                tool_calls = msg.get("tool_calls")
                if tool_calls:
                    total_chars += _serialized_len(tool_calls)

    # Top-level system prompt (Anthropic /v1/messages)
    system_prompt = body.get("system")
    if system_prompt is not None:
        total_chars += _count_text_blocks(system_prompt)

    # Tool / function schemas
    tools = body.get("tools")
    if tools:
        total_chars += _serialized_len(tools)

    # Raw completions format
    prompt = body.get("prompt")
    if isinstance(prompt, str):
        total_chars += len(prompt)
    elif isinstance(prompt, list):
        for item in prompt:
            if isinstance(item, str):
                total_chars += len(item)

    # OpenAI Responses API input format
    responses_input = body.get("input")
    if responses_input is not None:
        total_chars += _count_text_blocks(responses_input)

    return int(total_chars / chars_per_token)
