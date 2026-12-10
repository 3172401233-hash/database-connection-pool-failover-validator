"""Typed errors for the database failover validator."""

from __future__ import annotations


class ValidatorError(Exception):
    """Base class for expected validation/protocol failures."""


class CapacityExceeded(ValidatorError):
    """A bounded registry or queue reached its entry/byte limit."""

    def __init__(self, resource: str, reason: str, limit: int, current: int):
        super().__init__(f"{resource} capacity exceeded ({reason}): {current} >= {limit}")
        self.resource = resource
        self.reason = reason
        self.limit = limit
        self.current = current


class ProtocolError(ValidatorError):
    """A message or state transition violates the safe protocol."""

    def __init__(self, code: str, message: str, evidence: dict | None = None):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.evidence = evidence or {}


class ConnectionBoundError(ProtocolError):
    """A pool operation tried to release a connection still owned by a tx."""


class RoutingError(ProtocolError):
    """No valid serving instance exists for a request."""


class TransactionStateError(ProtocolError):
    """A transaction cannot accept the requested transition."""


class DuplicateOutcomeError(ProtocolError):
    """An outcome was applied more than once."""
