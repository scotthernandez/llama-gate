"""Llama-Gate: Token-budget dynamic admission controller and reverse proxy for llama.cpp."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .config import GateConfig
from .gate import DynamicAdmissionGate
from .tokens import estimate_prompt_tokens

if TYPE_CHECKING:
    from .proxy import create_app

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "GateConfig",
    "DynamicAdmissionGate",
    "estimate_prompt_tokens",
    "create_app",
]


def __getattr__(name: str) -> Any:
    if name == "create_app":
        from .proxy import create_app

        return create_app
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
