"""Independent invariant audit for the safe protocol and report gates."""

from __future__ import annotations

from typing import Any

from .model import TransactionState, Violation


TERMINAL_STATES = {
    TransactionState.COMMITTED,
    TransactionState.ROLLED_BACK,
    TransactionState.RECOVERED_COMMIT,
    TransactionState.RECOVERED_ROLLBACK,
    TransactionState.FAILED,
}


class InvariantMonitor:
    def __init__(self) -> None:
        self.violations: list[Violation] = []

    def record(self, kind: str, at_ms: int, message: str, evidence: dict[str, Any] | None = None) -> Violation:
        violation = Violation(kind=kind, at_ms=at_ms, message=message, evidence=evidence or {})
        self.violations.append(violation)
        return violation

    def audit(self, system: Any) -> list[Violation]:
        self.violations.clear()
        self._audit_transactions(system)
        self._audit_outcomes(system)
        self._audit_statements(system)
        self._audit_connections(system)
        self._audit_reads(system)
        self._audit_message_routing(system)
        return list(self.violations)

    def _audit_transactions(self, system: Any) -> None:
        for txn in system.transactions.values():
            if txn.binding_tokens != [txn.connection_token]:
                self.record(
                    "TRANSACTION_MULTIPLE_CONNECTION_GENERATIONS",
                    txn.finished_at_ms or txn.created_at_ms,
                    f"{txn.txn_id} changed or accumulated connection generations",
                    {"txn_id": txn.txn_id, "binding_tokens": list(txn.binding_tokens)},
                )
            if txn.outcome_applications > 1:
                self.record(
                    "DUPLICATE_OUTCOME_APPLIED",
                    txn.finished_at_ms or txn.created_at_ms,
                    f"{txn.txn_id} applied {txn.outcome_applications} outcomes",
                    {"txn_id": txn.txn_id, "count": txn.outcome_applications},
                )
            if txn.state in TERMINAL_STATES and txn.outcome_applications != 1:
                self.record(
                    "TERMINAL_TRANSACTION_WITHOUT_EXACTLY_ONE_OUTCOME",
                    txn.finished_at_ms or txn.created_at_ms,
                    f"{txn.txn_id} is {txn.state.value} with {txn.outcome_applications} applied outcomes",
                    {"txn_id": txn.txn_id, "state": txn.state.value},
                )
            if txn.state in (TransactionState.COMMITTED, TransactionState.RECOVERED_COMMIT):
                count = system.database.applied_txn_ids.count(txn.txn_id)
                if count != 1:
                    self.record(
                        "COMMIT_EFFECT_NOT_EXACTLY_ONCE",
                        txn.finished_at_ms or txn.created_at_ms,
                        f"{txn.txn_id} has {count} durable commit applications",
                        {"txn_id": txn.txn_id, "applied_count": count},
                    )

    def _audit_outcomes(self, system: Any) -> None:
        for outcome in system.outcomes.values():
            if outcome.delivered_count > 1:
                self.record(
                    "OUTCOME_DELIVERED_MORE_THAN_ONCE",
                    outcome.created_at_ms,
                    f"{outcome.result_id} delivered {outcome.delivered_count} times",
                    {"result_id": outcome.result_id, "txn_id": outcome.txn_id},
                )
            txn = system.transactions.get(outcome.txn_id)
            if txn is not None and outcome.connection_token != txn.connection_token:
                self.record(
                    "OUTCOME_BINDING_MISMATCH",
                    outcome.created_at_ms,
                    f"{outcome.result_id} does not match {outcome.txn_id} binding",
                    {"outcome_token": outcome.connection_token, "txn_token": txn.connection_token},
                )

    def _audit_statements(self, system: Any) -> None:
        manager = system.session_manager
        for statement in manager.statements.values():
            session = manager.sessions.get(statement.connection_token)
            if session is None:
                self.record(
                    "ORPHAN_PREPARED_STATEMENT",
                    statement.created_at_ms,
                    f"{statement.handle} remains after its connection session closed",
                    {"handle": statement.handle, "connection_token": statement.connection_token},
                )
                continue
            if statement.key not in session.statement_handles.values():
                self.record(
                    "PREPARED_STATEMENT_NOT_LINKED_TO_SESSION",
                    statement.created_at_ms,
                    f"{statement.handle} is not linked by its owning session",
                    {"handle": statement.handle},
                )

    def _audit_connections(self, system: Any) -> None:
        for pool in system.pools.values():
            for lease in pool.connections.values():
                if lease.active_txn_id is not None:
                    self.record(
                        "CONNECTION_RELEASED_WITH_BOUND_TRANSACTION",
                        lease.last_used_at_ms,
                        f"{lease.token} still binds {lease.active_txn_id}",
                        {"pool": pool.name, "token": lease.token, "txn_id": lease.active_txn_id},
                    )
                if lease.state.value in {"commit_pending", "result_pending", "fenced"}:
                    self.record(
                        "CONNECTION_LEFT_IN_UNSAFE_PENDING_STATE",
                        lease.last_used_at_ms,
                        f"{lease.token} remains {lease.state.value}",
                        {"pool": pool.name, "token": lease.token, "state": lease.state.value},
                    )

    def _audit_reads(self, system: Any) -> None:
        for observation in getattr(system, "read_observations", []):
            node_id = observation.get("actual_node_id") or observation.get("node_id")
            at_ms = observation.get("at_ms", 0)
            if not system.topology.authorize_read(node_id):
                self.record(
                    "READ_SERVED_BY_WRONG_INSTANCE",
                    at_ms,
                    f"read {observation.get('request_id')} was served by {node_id}",
                    observation,
                )
            if observation.get("actual_node_id") != observation.get("route_node_id"):
                self.record(
                    "READ_RESULT_ROUTE_MISMATCH",
                    at_ms,
                    f"read {observation.get('request_id')} route and result differ",
                    observation,
                )

    def _audit_message_routing(self, system: Any) -> None:
        for item in getattr(system, "misrouted_results", []):
            self.record(
                "LATE_RESULT_WRITTEN_TO_ANOTHER_TRANSACTION",
                item.get("at_ms", 0),
                item.get("message", "a late result crossed transaction bindings"),
                item,
            )


def collect_memory_snapshot(system: Any) -> dict[str, dict[str, Any]]:
    snapshots: dict[str, dict[str, Any]] = {}
    for pool in system.pools.values():
        snapshots[f"connections:{pool.name}"] = pool.connections.snapshot()
        snapshots[f"wait_queue:{pool.name}"] = pool.wait_queue.snapshot()
    session_snapshot = system.session_manager.snapshot()
    snapshots["connection_sessions"] = session_snapshot["sessions"]
    snapshots["prepared_statements"] = session_snapshot["prepared_statements"]
    snapshots["transactions"] = system.transactions.snapshot()
    snapshots["outcomes"] = system.outcomes.snapshot()
    snapshots["reconnect_states"] = system.reconnect_states.snapshot()
    snapshots["reconnect_queue"] = system.reconnect_queue.snapshot()
    snapshots["durable_wal"] = system.database.wal.snapshot()
    return snapshots
