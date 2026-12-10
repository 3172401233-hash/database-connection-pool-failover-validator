"""Domain model for generations, connections, transactions and outcomes."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional


class NodeRole(str, Enum):
    PRIMARY = "primary"
    REPLICA = "replica"
    FENCED = "fenced"
    OFFLINE = "offline"


class NodeHealth(str, Enum):
    HEALTHY = "healthy"
    RECOVERING = "recovering"
    FENCED = "fenced"
    OFFLINE = "offline"


class ConnectionState(str, Enum):
    OPENING = "opening"
    IDLE = "idle"
    CHECKED_OUT = "checked_out"
    ACTIVE_TX = "active_tx"
    COMMIT_PENDING = "commit_pending"
    RESULT_PENDING = "result_pending"
    DRAINING = "draining"
    FENCED = "fenced"
    CLOSED = "closed"


class TransactionState(str, Enum):
    ACTIVE = "active"
    COMMITTING = "committing"
    COMMITTED = "committed"
    ROLLING_BACK = "rolling_back"
    ROLLED_BACK = "rolled_back"
    RECOVERING = "recovering"
    RECOVERED_COMMIT = "recovered_commit"
    RECOVERED_ROLLBACK = "recovered_rollback"
    FAILED = "failed"


class ReconnectState(str, Enum):
    QUEUED = "queued"
    ADMITTED = "admitted"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    REJECTED = "rejected"
    TIMEOUT = "timeout"


class OutcomeKind(str, Enum):
    COMMIT = "COMMIT"
    ROLLBACK = "ROLLBACK"


@dataclass(frozen=True)
class ResourceLimits:
    """Hard caps for every mutable state table in the validator."""

    max_connections_per_pool: int = 12
    max_transactions: int = 256
    max_prepared_statements: int = 512
    max_wait_queue: int = 128
    max_reconnect_queue: int = 64
    max_reconnect_states: int = 128
    max_outcomes: int = 1024
    max_audit_events: int = 4096
    connection_bytes: int = 262_144
    transaction_bytes: int = 262_144
    statement_bytes: int = 262_144
    session_bytes: int = 131_072
    wait_bytes: int = 65_536
    reconnect_bytes: int = 65_536
    outcome_bytes: int = 262_144
    wal_entries: int = 1024
    wal_bytes: int = 262_144
    max_session_variables: int = 32
    max_variable_bytes: int = 4096


@dataclass(frozen=True)
class SloConfig:
    recovery_deadline_ms: int = 5_000
    min_throughput_ratio: float = 0.80
    max_p99_ratio: float = 1.15
    workload_duration_ms: int = 60_000
    baseline_requests: int = 12_000
    seed: int = 79_648


@dataclass
class Node:
    node_id: str
    role: NodeRole
    health: NodeHealth
    epoch: int
    endpoint: str
    leader_epoch: int = 1
    data_version: int = 100
    lag_ms: int = 0

    def serves_read(self, current_epoch: int, max_lag_ms: int = 200) -> bool:
        return (
            self.health == NodeHealth.HEALTHY
            and self.role in (NodeRole.PRIMARY, NodeRole.REPLICA)
            and self.leader_epoch == current_epoch
            and self.lag_ms <= max_lag_ms
        )

    def memory_bytes(self) -> int:
        return 160 + len(self.node_id) * 2 + len(self.endpoint) * 2

    def as_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "role": self.role.value,
            "health": self.health.value,
            "epoch": self.epoch,
            "leader_epoch": self.leader_epoch,
            "data_version": self.data_version,
            "lag_ms": self.lag_ms,
            "endpoint": self.endpoint,
        }


@dataclass(frozen=True)
class RouteDecision:
    request_id: str
    tenant_id: str
    read_only: bool
    node_id: str
    epoch: int
    at_ms: int
    reason: str
    preference: str = "write"

    def as_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "tenant_id": self.tenant_id,
            "read_only": self.read_only,
            "node_id": self.node_id,
            "epoch": self.epoch,
            "at_ms": self.at_ms,
            "reason": self.reason,
            "preference": self.preference,
        }


@dataclass
class ConnectionLease:
    """One concrete connection incarnation.

    ``slot_id`` is the reusable pool/wire identifier.  ``token`` is unique
    for every incarnation and is the correlation identity used by all safe
    protocol messages.
    """

    token: str
    slot_id: int
    pool_name: str
    tenant_id: str
    node_id: str
    epoch: int
    created_at_ms: int
    last_used_at_ms: int
    state: ConnectionState = ConnectionState.OPENING
    active_txn_id: Optional[str] = None
    shrink_eviction_requested: bool = False
    close_reason: Optional[str] = None

    @property
    def wire_id(self) -> str:
        return f"conn-{self.slot_id:02d}"

    @property
    def generation_key(self) -> str:
        return f"{self.node_id}:epoch-{self.epoch}:slot-{self.slot_id}"

    def memory_bytes(self) -> int:
        return (
            224
            + len(self.token) * 2
            + len(self.pool_name) * 2
            + len(self.tenant_id) * 2
            + len(self.node_id) * 2
            + (len(self.close_reason or "") * 2)
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "token": self.token,
            "slot_id": self.slot_id,
            "wire_id": self.wire_id,
            "pool_name": self.pool_name,
            "tenant_id": self.tenant_id,
            "node_id": self.node_id,
            "epoch": self.epoch,
            "state": self.state.value,
            "active_txn_id": self.active_txn_id,
            "shrink_eviction_requested": self.shrink_eviction_requested,
            "close_reason": self.close_reason,
            "created_at_ms": self.created_at_ms,
            "last_used_at_ms": self.last_used_at_ms,
        }


@dataclass
class PreparedStatement:
    key: str
    handle: str
    name: str
    sql: str
    tenant_id: str
    connection_token: str
    slot_id: int
    epoch: int
    created_at_ms: int
    parameter_count: int = 0

    def memory_bytes(self) -> int:
        return 192 + len(self.key) * 2 + len(self.handle) * 2 + len(self.name) * 2 + len(self.sql) * 2

    def as_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "handle": self.handle,
            "name": self.name,
            "sql": self.sql,
            "tenant_id": self.tenant_id,
            "connection_token": self.connection_token,
            "slot_id": self.slot_id,
            "epoch": self.epoch,
            "created_at_ms": self.created_at_ms,
            "parameter_count": self.parameter_count,
        }


@dataclass
class SessionState:
    connection_token: str
    tenant_id: str
    created_at_ms: int
    variables: dict[str, str] = field(default_factory=dict)
    statement_handles: dict[str, str] = field(default_factory=dict)

    def memory_bytes(self) -> int:
        variable_bytes = sum(len(k) + len(v) for k, v in self.variables.items())
        handle_bytes = sum(len(k) + len(v) for k, v in self.statement_handles.items())
        return 128 + len(self.connection_token) * 2 + len(self.tenant_id) * 2 + (variable_bytes + handle_bytes) * 2


@dataclass(frozen=True)
class WriteEffect:
    op_id: str
    tenant_id: str
    account: str
    amount: int
    key: str


@dataclass
class Transaction:
    txn_id: str
    tenant_id: str
    pool_name: str
    slot_id: int
    connection_token: str
    node_id: str
    epoch: int
    created_at_ms: int
    read_only: bool = False
    state: TransactionState = TransactionState.ACTIVE
    idempotency_key: Optional[str] = None
    outcome_id: Optional[str] = None
    outcome_key: Optional[str] = None
    commit_record_id: Optional[str] = None
    provisional_writes: list[WriteEffect] = field(default_factory=list)
    executed_statement_handles: list[str] = field(default_factory=list)
    binding_tokens: list[str] = field(default_factory=list)
    outcome_applications: int = 0
    duplicate_outcome_requests: int = 0
    recovery_action: Optional[str] = None
    finished_at_ms: Optional[int] = None

    def __post_init__(self) -> None:
        if not self.binding_tokens:
            self.binding_tokens.append(self.connection_token)

    def bind(self, connection_token: str) -> None:
        if connection_token != self.connection_token:
            raise ValueError("a transaction cannot change its sole connection generation")
        if self.binding_tokens != [connection_token]:
            self.binding_tokens.append(connection_token)

    def memory_bytes(self) -> int:
        write_bytes = sum(len(e.key) + len(e.op_id) for e in self.provisional_writes)
        statement_bytes = sum(len(handle) for handle in self.executed_statement_handles)
        return (
            256
            + len(self.txn_id) * 2
            + len(self.tenant_id) * 2
            + len(self.pool_name) * 2
            + len(self.connection_token) * 2
            + len(self.node_id) * 2
            + (write_bytes + statement_bytes) * 2
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "txn_id": self.txn_id,
            "tenant_id": self.tenant_id,
            "pool_name": self.pool_name,
            "slot_id": self.slot_id,
            "connection_token": self.connection_token,
            "node_id": self.node_id,
            "epoch": self.epoch,
            "state": self.state.value,
            "read_only": self.read_only,
            "idempotency_key": self.idempotency_key,
            "outcome_id": self.outcome_id,
            "outcome_key": self.outcome_key,
            "commit_record_id": self.commit_record_id,
            "write_count": len(self.provisional_writes),
            "statement_count": len(self.executed_statement_handles),
            "binding_tokens": list(self.binding_tokens),
            "outcome_applications": self.outcome_applications,
            "duplicate_outcome_requests": self.duplicate_outcome_requests,
            "recovery_action": self.recovery_action,
            "created_at_ms": self.created_at_ms,
            "finished_at_ms": self.finished_at_ms,
        }


@dataclass
class OutcomeEnvelope:
    result_id: str
    idempotency_key: str
    txn_id: str
    tenant_id: str
    pool_name: str
    outcome: OutcomeKind
    connection_token: str
    slot_id: int
    epoch: int
    node_id: str
    created_at_ms: int
    reason: str = ""
    attempts: int = 0
    delivered_count: int = 0
    source: str = "protocol"

    def memory_bytes(self) -> int:
        fields = [
            self.result_id,
            self.idempotency_key,
            self.txn_id,
            self.tenant_id,
            self.pool_name,
            self.connection_token,
            self.node_id,
            self.reason,
            self.outcome.value,
            self.source,
        ]
        return 192 + sum(len(value) * 2 for value in fields)

    def as_dict(self) -> dict[str, Any]:
        return {
            "result_id": self.result_id,
            "idempotency_key": self.idempotency_key,
            "txn_id": self.txn_id,
            "tenant_id": self.tenant_id,
            "pool_name": self.pool_name,
            "outcome": self.outcome.value,
            "connection_token": self.connection_token,
            "slot_id": self.slot_id,
            "epoch": self.epoch,
            "node_id": self.node_id,
            "created_at_ms": self.created_at_ms,
            "reason": self.reason,
            "attempts": self.attempts,
            "delivered_count": self.delivered_count,
            "source": self.source,
        }


@dataclass
class WaitTicket:
    ticket_id: str
    pool_name: str
    tenant_id: str
    requested_at_ms: int
    deadline_ms: int
    reason: str = "pool_capacity"

    def memory_bytes(self) -> int:
        return 128 + sum(len(value) * 2 for value in (self.ticket_id, self.pool_name, self.tenant_id, self.reason))


@dataclass
class ReconnectAttempt:
    reconnect_id: str
    tenant_id: str
    pool_name: str
    requested_at_ms: int
    old_connection_token: Optional[str] = None
    old_slot_id: Optional[int] = None
    state: ReconnectState = ReconnectState.QUEUED
    admitted_at_ms: Optional[int] = None
    connected_token: Optional[str] = None
    connected_slot_id: Optional[int] = None
    completed_at_ms: Optional[int] = None
    failure_code: Optional[str] = None

    def memory_bytes(self) -> int:
        values = [
            self.reconnect_id,
            self.tenant_id,
            self.pool_name,
            self.state.value,
            self.old_connection_token or "",
            self.connected_token or "",
            self.failure_code or "",
        ]
        return 192 + sum(len(value) * 2 for value in values)

    def as_dict(self) -> dict[str, Any]:
        return {
            "reconnect_id": self.reconnect_id,
            "tenant_id": self.tenant_id,
            "pool_name": self.pool_name,
            "requested_at_ms": self.requested_at_ms,
            "old_connection_token": self.old_connection_token,
            "old_slot_id": self.old_slot_id,
            "state": self.state.value,
            "admitted_at_ms": self.admitted_at_ms,
            "connected_token": self.connected_token,
            "connected_slot_id": self.connected_slot_id,
            "completed_at_ms": self.completed_at_ms,
            "failure_code": self.failure_code,
        }


@dataclass
class WireResult:
    """A late/asynchronous result message, possibly carrying a reused slot."""

    result_id: str
    txn_id: str
    slot_id: int
    connection_token: Optional[str]
    epoch: int
    outcome: str
    sent_at_ms: int
    source_node: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "result_id": self.result_id,
            "txn_id": self.txn_id,
            "slot_id": self.slot_id,
            "connection_token": self.connection_token,
            "epoch": self.epoch,
            "outcome": self.outcome,
            "sent_at_ms": self.sent_at_ms,
            "source_node": self.source_node,
        }


@dataclass
class Violation:
    kind: str
    at_ms: int
    message: str
    evidence: dict[str, Any] = field(default_factory=dict)
    severity: str = "critical"

    def as_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "at_ms": self.at_ms,
            "message": self.message,
            "evidence": self.evidence,
            "severity": self.severity,
        }


@dataclass
class RecoveryRecord:
    txn_id: str
    action: str
    started_at_ms: int
    completed_at_ms: int
    duration_ms: int
    reason: str
    outcome_id: str
    commit_record_found: bool

    def as_dict(self) -> dict[str, Any]:
        return {
            "txn_id": self.txn_id,
            "action": self.action,
            "started_at_ms": self.started_at_ms,
            "completed_at_ms": self.completed_at_ms,
            "duration_ms": self.duration_ms,
            "reason": self.reason,
            "outcome_id": self.outcome_id,
            "commit_record_found": self.commit_record_found,
        }
