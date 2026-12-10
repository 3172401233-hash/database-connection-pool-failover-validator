"""Scenario loading and deterministic campaign construction."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Optional

from .model import ResourceLimits

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CANONICAL_PATH = ROOT / "scenarios" / "canonical_failover.json"
DEFAULT_MEMORY_PATH = ROOT / "scenarios" / "memory_pressure.json"


def load_json(path: str | Path) -> dict[str, Any]:
    with Path(path).open("r", encoding="utf-8") as handle:
        return json.load(handle)


def load_canonical_scenario(path: Optional[str | Path] = None) -> dict[str, Any]:
    return load_json(path or DEFAULT_CANONICAL_PATH)


def load_memory_scenario(path: Optional[str | Path] = None) -> dict[str, Any]:
    return load_json(path or DEFAULT_MEMORY_PATH)


def resource_limits_from_scenario(scenario: dict[str, Any]) -> ResourceLimits:
    limits = scenario.get("limits", {})
    allowed = set(ResourceLimits.__dataclass_fields__)  # type: ignore[attr-defined]
    return ResourceLimits(**{key: value for key, value in limits.items() if key in allowed})


def project_paths() -> dict[str, Path]:
    return {
        "root": ROOT,
        "canonical": DEFAULT_CANONICAL_PATH,
        "memory": DEFAULT_MEMORY_PATH,
        "artifacts": ROOT / "artifacts",
        "tests": ROOT / "tests",
    }
