"""Deterministic hashing and PRNG helpers (standard library only)."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Callable


def canonical_json(value: Any) -> str:
    """Serialize a value with sorted keys and stable separators."""
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def fingerprint(value: Any) -> str:
    return sha256_text(canonical_json(value))[:16]


def seeded_rng(seed: int) -> Callable[[], float]:
    """Deterministic xorshift32 returning values in ``[0, 1)``."""
    state = int(seed) & 0xFFFFFFFF or 0x9E3779B9

    def random() -> float:
        nonlocal state
        state = (state + 0x6D2B79F5) & 0xFFFFFFFF
        value = state
        value ^= (value << 13) & 0xFFFFFFFF
        value ^= value >> 17
        value ^= (value << 5) & 0xFFFFFFFF
        state = value & 0xFFFFFFFF
        return state / 4294967296.0

    return random
