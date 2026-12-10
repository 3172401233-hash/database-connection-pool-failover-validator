"""Database connection pool failover validator.

A stdlib-only deterministic simulator/reference protocol for generation-bound
transactions, connection-scoped session state, idempotent outcomes, bounded
resources and failover SLO gates.
"""

from .acceptance import evaluate_canonical, run_acceptance
from .engine import run_canonical, run_memory_pressure
from .naive import EXPECTED_NAIVE_KINDS, run_naive_control
from .model import ResourceLimits, SloConfig
from .workload import paired_performance

__version__ = "1.0.0"

__all__ = [
    "EXPECTED_NAIVE_KINDS",
    "ResourceLimits",
    "SloConfig",
    "evaluate_canonical",
    "paired_performance",
    "run_acceptance",
    "run_canonical",
    "run_memory_pressure",
    "run_naive_control",
]
