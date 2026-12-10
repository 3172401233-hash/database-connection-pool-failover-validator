"""Safe database pool/transaction coordinator used by the canonical replay."""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Optional

from .bounded import BoundedQueue, BoundedRegistry, TraceRecorder
from .database import DurableDatabase
from .errors import ConnectionBoundError, ProtocolError, RoutingError, TransactionStateError
from .model import (
    ConnectionState,
    OutcomeKind,
    OutcomeEnvelope,
    RecoveryRecord,
    ReconnectAttempt,
    ReconnectState,
    ResourceLimits,
    Transaction,
    TransactionState,
    WireResult,
    WriteEffect,
)
from .pool import ConnectionPool
from .sessions import SessionManager
from .topology import Topology
from .verifier import InvariantMonitor, collect_memory_snapshot


class SafeDatabaseSystem:
    def __init__(
        self,
        limits: Optional[ResourceLimits] = None,
        trace_path: Optional[str] = None,
        topology: Optional[Topology] = None,
    ):
        self.limits = limits or ResourceLimits()
        self.trace = TraceRecorder(trace_path, self.limits.max_audit_events)
        self.topology = topology or Topology()
        self.database = DurableDatabase(self.limits)
        self.session_manager = SessionManager(self.limits)
        self.transactions = BoundedRegistry(
            "transactions", self.limits.max_transactions, self.limits.transaction_bytes
        )
        self.outcomes = BoundedRegistry(
            "outcomes", self.limits.max_outcomes, self.limits.outcome_bytes
        )
        self.reconnect_states = BoundedRegistry(
            "reconnect_states",
            self.limits.max_reconnect_states,
            self.limits.reconnect_bytes,
        )
        self.reconnect_queue = BoundedQueue(
            "reconnect_queue",
            self.limits.max_reconnect_queue,
            self.limits.reconnect_bytes,
        )
        self.pools = {
            "pool-a": ConnectionPool("pool-a", "tenant-a", self.limits, max_connections=10),
            "pool-b": ConnectionPool("pool-b", "tenant-b", self.limits, max_connections=8),
        }
        self.monitor = InvariantMonitor()
        self.blocked: list[dict[str, Any]] = []
        self.recoveries: list[RecoveryRecord] = []
        self.read_observations: list[dict[str, Any]] = []
        self.misrouted_results: list[dict[str, Any]] = []
        self.shrink_results: list[dict[str, Any]] = []
        self.stats: dict[str, int] = defaultdict(int)

    def trace_event(self, code: str, at_ms: int, **evidence: Any) -> dict[str, Any]:
        return self.trace.record(code, at_ms, **evidence)

    def block(self, code: str, at_ms: int, message: str, evidence: Optional[dict] = None) -> dict[str, Any]:
        event = self.trace.record("BLOCK_" + code, at_ms, message=message, evidence=evidence or {})
        record = {"code": code, "at_ms": at_ms, "message": message, "evidence": evidence or {}}
        self.blocked.append(record)
        self.stats["blocked_" + code] += 1
        return event

    def pool(self, pool_name: str) -> ConnectionPool:
        if pool_name not in self.pools:
            raise KeyError(f"unknown pool {pool_name}")
        return self.pools[pool_name]

    def begin_transaction(
        self,
        txn_id: str,
        pool_name: str,
        at_ms: int,
        *,
        request_id: Optional[str] = None,
        read_only: bool = False,
    ) -> Transaction:
        pool = self.pool(pool_name)
        route = self.topology.route_write(request_id or txn_id, pool.tenant_id, at_ms)
        lease = pool.checkout(route, at_ms)
        self.session_manager.create_session(lease, at_ms)
        txn = Transaction(
            txn_id=txn_id,
            tenant_id=pool.tenant_id,
            pool_name=pool.name,
            slot_id=lease.slot_id,
            connection_token=lease.token,
            node_id=route.node_id,
            epoch=route.epoch,
            created_at_ms=at_ms,
            read_only=read_only,
        )
        self.transactions.add(txn_id, txn)
        pool.bind_transaction(lease, txn_id, at_ms)
        self.stats["transactions_begin"] += 1
        self.trace.record(
            "TX_BEGIN",
            at_ms,
            txn_id=txn_id,
            pool=pool.name,
            slot_id=lease.slot_id,
            connection_token=lease.token,
            node_id=route.node_id,
            epoch=route.epoch,
        )
        return txn

    def get_transaction(self, txn_id: str) -> Transaction:
        txn = self.transactions.get(txn_id)
        if txn is None:
            raise KeyError(f"unknown transaction {txn_id}")
        return txn

    def _active_binding(self, txn: Transaction) -> tuple[ConnectionPool, Any, Any]:
        pool = self.pool(txn.pool_name)
        lease = pool.get(txn.connection_token)
        session = self.session_manager.get_session(txn.connection_token)
        if lease is None or lease.active_txn_id != txn.txn_id:
            raise ProtocolError("BINDING_LOST", f"{txn.txn_id} no longer owns {txn.connection_token}")
        return pool, lease, session

    def set_variable(self, txn_id: str, name: str, value: str, at_ms: int) -> None:
        txn = self.get_transaction(txn_id)
        _, _, session = self._active_binding(txn)
        self.session_manager.set_variable(session, name, value)
        self.trace.record(
            "SESSION_VARIABLE_SET",
            at_ms,
            txn_id=txn_id,
            connection_token=txn.connection_token,
            name=name,
            value=value,
            inherited=False,
        )

    def prepare_statement(
        self,
        txn_id: str,
        handle: str,
        name: str,
        sql: str,
        at_ms: int,
        parameter_count: int = 0,
    ) -> Any:
        txn = self.get_transaction(txn_id)
        pool, lease, session = self._active_binding(txn)
        statement = self.session_manager.prepare(
            session, lease, handle, name, sql, at_ms, parameter_count
        )
        self.trace.record(
            "STATEMENT_PREPARED",
            at_ms,
            txn_id=txn_id,
            handle=handle,
            name=name,
            sql=sql,
            connection_token=lease.token,
            slot_id=lease.slot_id,
            owner_is_current_connection=True,
        )
        return statement

    def add_write(self, txn_id: str, op_id: str, account: str, amount: int, at_ms: int, key: Optional[str] = None) -> WriteEffect:
        txn = self.get_transaction(txn_id)
        effect = WriteEffect(
            op_id=op_id,
            tenant_id=txn.tenant_id,
            account=account,
            amount=int(amount),
            key=key or f"{txn_id}:{op_id}",
        )
        txn.provisional_writes.append(effect)
        self.trace.record(
            "WRITE_STAGED",
            at_ms,
            txn_id=txn_id,
            op_id=op_id,
            account=account,
            amount=amount,
            connection_token=txn.connection_token,
        )
        return effect

    def execute_prepared(self, txn_id: str, handle: str, at_ms: int, params: Optional[list] = None) -> dict:
        txn = self.get_transaction(txn_id)
        _, _, session = self._active_binding(txn)
        statement = self.session_manager.resolve(session, handle)
        if handle not in txn.executed_statement_handles:
            txn.executed_statement_handles.append(handle)
        result = {
            "txn_id": txn_id,
            "handle": handle,
            "sql": statement.sql,
            "connection_token": statement.connection_token,
            "params": params or [],
            "at_ms": at_ms,
        }
        self.trace.record("STATEMENT_EXECUTED", at_ms, **result)
        return result

    def commit_transaction(
        self,
        txn_id: str,
        at_ms: int,
        *,
        idempotency_key: Optional[str] = None,
        source: str = "protocol",
    ) -> OutcomeEnvelope:
        txn = self.get_transaction(txn_id)
        if txn.state in (TransactionState.COMMITTED, TransactionState.RECOVERED_COMMIT):
            txn.duplicate_outcome_requests += 1
            assert txn.outcome_id is not None
            self.trace.record("COMMIT_DUPLICATE_REQUEST", at_ms, txn_id=txn_id, outcome_id=txn.outcome_id)
            return self.outcomes.require(txn.outcome_id)
        if txn.state in (TransactionState.ROLLED_BACK, TransactionState.RECOVERED_ROLLBACK):
            raise TransactionStateError("COMMIT_AFTER_ROLLBACK", f"{txn_id} is already rolled back")

        pool, lease, _ = self._active_binding(txn)
        if lease.state == ConnectionState.FENCED or txn.epoch != self.topology.epoch or txn.node_id != self.topology.primary_id:
            raise ProtocolError(
                "STALE_COMMIT_GENERATION",
                f"{txn_id} binding {txn.connection_token} is not on current epoch {self.topology.epoch}",
                {"txn_epoch": txn.epoch, "current_epoch": self.topology.epoch, "lease_state": lease.state.value},
            )

        key = idempotency_key or f"{txn_id}:COMMIT"
        txn.idempotency_key = key
        txn.state = TransactionState.COMMITTING
        pool.mark_commit_pending(lease)
        record = self.database.append_commit(
            txn.txn_id, key, txn.node_id, txn.epoch, at_ms, txn.provisional_writes
        )
        txn.commit_record_id = record.txn_id
        result_id = f"RES-{txn_id}-COMMIT"
        outcome = OutcomeEnvelope(
            result_id=result_id,
            idempotency_key=key,
            txn_id=txn.txn_id,
            tenant_id=txn.tenant_id,
            pool_name=pool.name,
            outcome=OutcomeKind.COMMIT,
            connection_token=txn.connection_token,
            slot_id=txn.slot_id,
            epoch=txn.epoch,
            node_id=txn.node_id,
            created_at_ms=at_ms,
            source=source,
        )
        self.outcomes.add(result_id, outcome)
        txn.outcome_id = result_id
        txn.outcome_key = key
        pool.mark_result_pending(lease)
        self.stats["commit_requests"] += 1
        self.trace.record(
            "COMMIT_DURABLE",
            at_ms,
            txn_id=txn_id,
            result_id=result_id,
            idempotency_key=key,
            commit_version=self.database.committed_versions,
            connection_token=txn.connection_token,
        )
        return outcome

    def rollback_transaction(
        self,
        txn_id: str,
        at_ms: int,
        *,
        reason: str = "client_rollback",
        source: str = "protocol",
        allow_stale_binding: bool = False,
    ) -> OutcomeEnvelope:
        txn = self.get_transaction(txn_id)
        if txn.state in (TransactionState.ROLLED_BACK, TransactionState.RECOVERED_ROLLBACK):
            assert txn.outcome_id is not None
            return self.outcomes.require(txn.outcome_id)
        if txn.state in (TransactionState.COMMITTED, TransactionState.RECOVERED_COMMIT):
            raise TransactionStateError("ROLLBACK_AFTER_COMMIT", f"{txn_id} is already committed")

        pool = self.pool(txn.pool_name)
        lease = pool.get(txn.connection_token)
        if not allow_stale_binding:
            _, active_lease, _ = self._active_binding(txn)
            if active_lease.state == ConnectionState.FENCED:
                raise ProtocolError("FENCED_ROLLBACK", f"{txn_id} is fenced and must use recovery")

        key = f"{txn_id}:ROLLBACK"
        txn.idempotency_key = key
        txn.state = TransactionState.ROLLING_BACK
        result_id = f"RES-{txn_id}-ROLLBACK"
        outcome = OutcomeEnvelope(
            result_id=result_id,
            idempotency_key=key,
            txn_id=txn.txn_id,
            tenant_id=txn.tenant_id,
            pool_name=pool.name,
            outcome=OutcomeKind.ROLLBACK,
            connection_token=txn.connection_token,
            slot_id=txn.slot_id,
            epoch=txn.epoch,
            node_id=txn.node_id,
            created_at_ms=at_ms,
            reason=reason,
            source=source,
        )
        self.outcomes.add(result_id, outcome)
        txn.outcome_id = result_id
        txn.outcome_key = key
        if lease is not None and lease.active_txn_id == txn_id:
            if lease.state != ConnectionState.FENCED:
                lease.state = ConnectionState.RESULT_PENDING
        self.stats["rollback_requests"] += 1
        self.trace.record("ROLLBACK_DECIDED", at_ms, txn_id=txn_id, result_id=result_id, reason=reason)
        return outcome

    def deliver_outcome(self, result_id: str, at_ms: int, *, recovered: bool = False) -> Transaction:
        outcome = self.outcomes.require(result_id)
        outcome.attempts += 1
        txn = self.get_transaction(outcome.txn_id)
        pool = self.pool(outcome.pool_name)

        if outcome.delivered_count >= 1 or txn.outcome_applications >= 1:
            self.trace.record(
                "OUTCOME_DELIVERY_DEDUP",
                at_ms,
                result_id=result_id,
                txn_id=txn.txn_id,
                delivered_count=outcome.delivered_count,
            )
            return txn

        lease = pool.get(outcome.connection_token)
        if lease is None:
            raise ProtocolError(
                "OUTCOME_BINDING_GONE",
                f"result {result_id} cannot find connection {outcome.connection_token}",
                {"result_id": result_id, "token": outcome.connection_token},
            )
        if outcome.connection_token != txn.connection_token:
            raise ProtocolError("OUTCOME_TXN_MISMATCH", "outcome and transaction bindings differ")

        if outcome.outcome == OutcomeKind.COMMIT:
            txn.state = TransactionState.RECOVERED_COMMIT if recovered else TransactionState.COMMITTED
        else:
            txn.state = TransactionState.RECOVERED_ROLLBACK if recovered else TransactionState.ROLLED_BACK
        txn.outcome_applications += 1
        outcome.delivered_count += 1
        txn.finished_at_ms = at_ms
        self.trace.record(
            "OUTCOME_APPLIED",
            at_ms,
            result_id=result_id,
            txn_id=txn.txn_id,
            outcome=outcome.outcome.value,
            state=txn.state.value,
            recovered=recovered,
            connection_token=outcome.connection_token,
        )
        release_status = pool.release_binding(lease, at_ms)
        if lease.state == ConnectionState.CLOSED:
            self.session_manager.close_session(lease.token)
        self.trace.record(
            "CONNECTION_BINDING_RELEASED",
            at_ms,
            txn_id=txn.txn_id,
            connection_token=lease.token,
            release_status=release_status,
            slot_id=lease.slot_id,
        )
        return txn

    def failover(self, at_ms: int, new_primary_id: str = "db-b") -> dict:
        old_primary, new_primary = self.topology.failover(new_primary_id, at_ms)
        old_epoch = self.topology.epoch - 1
        fenced: list[dict] = []
        for pool in self.pools.values():
            leases = pool.fence_generation(old_epoch, at_ms)
            fenced.extend(lease.as_dict() for lease in leases)
        event = self.trace.record(
            "PRIMARY_FAILOVER",
            at_ms,
            old_primary=old_primary.node_id,
            new_primary=new_primary.node_id,
            epoch=self.topology.epoch,
            fenced_bindings=fenced,
        )
        self.stats["failovers"] += 1
        return {"old": old_primary.as_dict(), "new": new_primary.as_dict(), "fenced": fenced, "event": event}

    def mark_old_node_recovering(self, node_id: str, at_ms: int) -> None:
        node = self.topology.mark_recovering(node_id)
        self.trace.record("OLD_NODE_RECOVERING", at_ms, node=node.as_dict())

    def shrink_pool(self, pool_name: str, target_total: int, at_ms: int) -> dict:
        result = self.pool(pool_name).shrink(target_total, at_ms)
        payload = result.as_dict()
        self.shrink_results.append(payload)
        self.trace.record("POOL_SHRINK", at_ms, pool=pool_name, **payload)
        return payload

    def attempt_release_slot(self, pool_name: str, slot_id: int, at_ms: int, reason: str = "pool_shrink") -> tuple[Optional[Any], Optional[ProtocolError]]:
        pool = self.pool(pool_name)
        try:
            lease = pool.request_release_slot(slot_id, at_ms, reason)
        except ConnectionBoundError as exc:
            self.block(exc.code, at_ms, str(exc), exc.evidence)
            return None, exc
        self.session_manager.close_session(lease.token)
        self.trace.record("POOL_SLOT_RELEASED", at_ms, pool=pool_name, slot_id=slot_id, token=lease.token)
        return lease, None

    def request_reconnect(
        self,
        reconnect_id: str,
        tenant_id: str,
        pool_name: str,
        at_ms: int,
        old_token: Optional[str] = None,
        old_slot_id: Optional[int] = None,
    ) -> ReconnectAttempt:
        attempt = ReconnectAttempt(
            reconnect_id=reconnect_id,
            tenant_id=tenant_id,
            pool_name=pool_name,
            requested_at_ms=at_ms,
            old_connection_token=old_token,
            old_slot_id=old_slot_id,
            state=ReconnectState.QUEUED,
        )
        self.reconnect_states.add(reconnect_id, attempt)
        self.reconnect_queue.put(attempt, key=reconnect_id)
        self.trace.record(
            "RECONNECT_QUEUED",
            at_ms,
            reconnect_id=reconnect_id,
            tenant_id=tenant_id,
            pool=pool_name,
            old_connection_token=old_token,
            old_slot_id=old_slot_id,
            queue_depth=len(self.reconnect_queue),
        )
        return attempt

    def complete_reconnect(self, reconnect_id: str, at_ms: int, *, preference: str = "write") -> dict:
        attempt = self.reconnect_states.require(reconnect_id)
        removed = self.reconnect_queue.remove_item(lambda item: item.reconnect_id == reconnect_id)
        if removed is not None:
            attempt = removed
        attempt.state = ReconnectState.ADMITTED
        attempt.admitted_at_ms = at_ms
        route = self.topology.route_write(reconnect_id, attempt.tenant_id, at_ms)
        lease = self.pool(attempt.pool_name).create_lease(at_ms, route)
        session = self.session_manager.create_session(lease, at_ms)
        attempt.state = ReconnectState.CONNECTED
        attempt.connected_token = lease.token
        attempt.connected_slot_id = lease.slot_id
        attempt.completed_at_ms = at_ms
        self.reconnect_states.add(reconnect_id, attempt)
        self.trace.record(
            "RECONNECT_CONNECTED",
            at_ms,
            reconnect_id=reconnect_id,
            tenant_id=attempt.tenant_id,
            pool=attempt.pool_name,
            new_connection_token=lease.token,
            new_slot_id=lease.slot_id,
            node_id=lease.node_id,
            epoch=lease.epoch,
            variables_copied_from_old_connection=0,
            prepared_statements_copied=0,
            session_variables=dict(session.variables),
            prepared_statements=list(session.statement_handles.keys()),
        )
        return {"attempt": attempt, "lease": lease, "session": session, "route": route}

    def execute_read(
        self,
        request_id: str,
        pool_name: str,
        at_ms: int,
        *,
        preference: str = "primary",
        preferred_node_id: Optional[str] = None,
        key: str = "account:balance",
    ) -> dict:
        pool = self.pool(pool_name)
        rerouted = False
        requested_node = preferred_node_id
        try:
            route = self.topology.route_read(
                request_id, pool.tenant_id, at_ms,
                preference=preference, preferred_node_id=preferred_node_id,
            )
        except RoutingError as exc:
            self.block(exc.code, at_ms, str(exc), {"request_id": request_id, "requested_node": preferred_node_id})
            route = self.topology.route_read(request_id, pool.tenant_id, at_ms, preference="primary")
            rerouted = True

        lease = pool.checkout(route, at_ms)
        node = self.topology.nodes[route.node_id]
        observation = {
            "request_id": request_id,
            "tenant_id": pool.tenant_id,
            "pool_name": pool_name,
            "at_ms": at_ms,
            "route_node_id": route.node_id,
            "actual_node_id": route.node_id,
            "requested_node_id": requested_node,
            "epoch": route.epoch,
            "data_version": node.data_version,
            "key": key,
            "rerouted": rerouted,
            "status": "ok",
        }
        self.read_observations.append(observation)
        pool.release_binding(lease, at_ms)
        self.trace.record("READ_SERVED", at_ms, **observation)
        if rerouted:
            self.trace.record(
                "BLOCK_READ_FENCED_INSTANCE",
                at_ms,
                request_id=request_id,
                requested_node=requested_node,
                rerouted_to=route.node_id,
            )
            self.block(
                "READ_FENCED_INSTANCE_REJECTED",
                at_ms,
                f"read {request_id} did not land on {requested_node}; rerouted to {route.node_id}",
                observation,
            )
        return observation

    def handle_wire_commit(self, message: dict[str, Any], at_ms: int) -> dict:
        pool_name = message.get("pool_name", "pool-a")
        pool = self.pool(pool_name)
        token = message.get("connection_token")
        slot_id = int(message["slot_id"])
        txn_id = message["txn_id"]
        lease = pool.get(token) if token else None
        current_token = pool.current_token_for_slot(slot_id)
        if lease is None or token != current_token:
            self.block(
                "STALE_COMMIT_CONNECTION_GENERATION",
                at_ms,
                f"commit {txn_id} arrived on reused/closed slot {slot_id} without a live incarnation",
                {"message": message, "current_token": current_token},
            )
            return {"accepted": False, "code": "STALE_CONNECTION_GENERATION"}
        txn = self.transactions.get(txn_id)
        if txn is None or txn.connection_token != token or txn.state in (
            TransactionState.COMMITTED,
            TransactionState.ROLLED_BACK,
            TransactionState.RECOVERED_COMMIT,
            TransactionState.RECOVERED_ROLLBACK,
        ):
            self.block(
                "STALE_COMMIT_AFTER_RECOVERY",
                at_ms,
                f"commit {txn_id} is unknown or already terminal",
                {"message": message, "txn_state": getattr(txn.state, "value", None)},
            )
            return {"accepted": False, "code": "TXN_TERMINAL_OR_BINDING_MISMATCH"}
        if lease.state == ConnectionState.FENCED or txn.epoch != self.topology.epoch:
            self.block("STALE_COMMIT_FENCED_EPOCH", at_ms, f"commit {txn_id} used fenced epoch", {"message": message})
            return {"accepted": False, "code": "FENCED_EPOCH"}
        outcome = self.commit_transaction(txn_id, at_ms, source="old_connection_recovery")
        return {"accepted": True, "outcome_id": outcome.result_id}

    def handle_wire_result(self, wire: WireResult, at_ms: int) -> dict:
        outcome = self.outcomes.get(wire.result_id)
        if outcome is None:
            self.block("UNKNOWN_RESULT_ID", at_ms, f"late result {wire.result_id} has no outcome record", wire.as_dict())
            return {"accepted": False, "code": "UNKNOWN_RESULT"}
        pool = self.pool(outcome.pool_name)
        current_token = pool.current_token_for_slot(wire.slot_id)
        lease = pool.get(wire.connection_token) if wire.connection_token else None
        if wire.connection_token != current_token or lease is None:
            self.block(
                "LATE_RESULT_STALE_INCARNATION",
                at_ms,
                f"result {wire.result_id} used old token for slot {wire.slot_id}; current token is {current_token}",
                {"wire": wire.as_dict(), "current_token": current_token},
            )
            return {"accepted": False, "code": "STALE_RESULT_INCARNATION"}
        if lease.active_txn_id is not None and wire.txn_id != lease.active_txn_id:
            self.misrouted_results.append({
                "at_ms": at_ms,
                "message": f"result {wire.result_id} for {wire.txn_id} targeted slot bound to {lease.active_txn_id}",
                "wire": wire.as_dict(),
                "current_txn_id": lease.active_txn_id,
            })
            self.block(
                "LATE_RESULT_TXN_MISMATCH",
                at_ms,
                "result/txn/slot binding mismatch rejected",
                {"wire": wire.as_dict(), "current_txn_id": lease.active_txn_id},
            )
            return {"accepted": False, "code": "TXN_BINDING_MISMATCH"}
        txn = self.deliver_outcome(wire.result_id, at_ms)
        return {"accepted": True, "txn_state": txn.state.value, "code": "DELIVERED_OR_DEDUPED"}

    def recover_pending(self, failover_at_ms: int, decision_at_ms: int, settle_at_ms: int) -> list[RecoveryRecord]:
        pending = [
            txn for txn in self.transactions.values()
            if txn.created_at_ms <= failover_at_ms
            and txn.state in {
                TransactionState.ACTIVE,
                TransactionState.COMMITTING,
                TransactionState.ROLLING_BACK,
                TransactionState.RECOVERING,
            }
        ]
        records: list[RecoveryRecord] = []
        for txn in pending:
            commit_record = self.database.find_commit(txn.txn_id)
            if commit_record is not None and commit_record.outcome == OutcomeKind.COMMIT.value:
                txn.state = TransactionState.RECOVERING
                txn.recovery_action = "RECOVER_COMMIT"
                outcome = self.outcomes.get(txn.outcome_id) if txn.outcome_id else None
                if outcome is None:
                    outcome = OutcomeEnvelope(
                        result_id=f"RES-{txn.txn_id}-RECOVERY-COMMIT",
                        idempotency_key=txn.idempotency_key or f"{txn.txn_id}:COMMIT",
                        txn_id=txn.txn_id,
                        tenant_id=txn.tenant_id,
                        pool_name=txn.pool_name,
                        outcome=OutcomeKind.COMMIT,
                        connection_token=txn.connection_token,
                        slot_id=txn.slot_id,
                        epoch=txn.epoch,
                        node_id=txn.node_id,
                        created_at_ms=decision_at_ms,
                        source="recovery_wal",
                    )
                    self.outcomes.add(outcome.result_id, outcome)
                    txn.outcome_id = outcome.result_id
                action = "RECOVER_COMMIT_FROM_WAL"
            else:
                txn.state = TransactionState.RECOVERING
                txn.recovery_action = "RECOVER_ROLLBACK"
                outcome = self.rollback_transaction(
                    txn.txn_id,
                    decision_at_ms,
                    reason="pre_failover_unfinished_transaction",
                    source="recovery_scan",
                    allow_stale_binding=True,
                )
                action = "ROLLBACK_UNCOMMITTED"
            record = RecoveryRecord(
                txn_id=txn.txn_id,
                action=action,
                started_at_ms=decision_at_ms,
                completed_at_ms=settle_at_ms,
                duration_ms=settle_at_ms - decision_at_ms,
                reason="epoch_failover_recovery_barrier",
                outcome_id=outcome.result_id,
                commit_record_found=commit_record is not None,
            )
            self.recoveries.append(record)
            records.append(record)
            self.trace.record(
                "RECOVERY_DECISION",
                decision_at_ms,
                **record.as_dict(),
                schedule_settle_at=settle_at_ms,
            )
        self.trace.record(
            "RECOVERY_SCAN_COMPLETE",
            decision_at_ms,
            pending_count=len(pending),
            recovered=len(records),
        )
        return records

    def audit(self) -> list[Any]:
        return self.monitor.audit(self)

    def memory_snapshot(self) -> dict[str, dict[str, Any]]:
        return collect_memory_snapshot(self)

    def final_summary(self) -> dict[str, Any]:
        violations = self.audit()
        return {
            "violations": [violation.as_dict() for violation in violations],
            "violation_count": len(violations),
            "blocked": list(self.blocked),
            "recoveries": [record.as_dict() for record in self.recoveries],
            "read_observations": list(self.read_observations),
            "misrouted_results": list(self.misrouted_results),
            "memory": self.memory_snapshot(),
            "trace_events": self.trace.as_list(),
            "stats": dict(self.stats),
            "topology": self.topology.snapshot(),
            "database": self.database.snapshot(),
        }
