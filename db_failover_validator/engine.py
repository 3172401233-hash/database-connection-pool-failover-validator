"""Deterministic canonical incident replay and memory-pressure flood."""

from __future__ import annotations

import heapq
from dataclasses import dataclass
from typing import Any, Callable, Optional

from .controller import SafeDatabaseSystem
from .errors import CapacityExceeded, ProtocolError, ValidatorError
from .model import (
    ConnectionLease,
    PreparedStatement,
    ReconnectAttempt,
    ReconnectState,
    ResourceLimits,
    SessionState,
    Transaction,
    WireResult,
    WaitTicket,
)
from .pool import ConnectionPool
from .scenario import load_canonical_scenario, load_memory_scenario, resource_limits_from_scenario
from .topology import Topology
from .workload import paired_performance


class VirtualScheduler:
    """Tiny deterministic heap scheduler; all times are integer milliseconds."""

    def __init__(self) -> None:
        self._heap: list[tuple[int, int, Callable[[int], None]]] = []
        self._sequence = 0
        self.now_ms = 0

    def schedule(self, at_ms: int, callback: Callable[[int], None]) -> None:
        self._sequence += 1
        heapq.heappush(self._heap, (int(at_ms), self._sequence, callback))

    def run(self) -> None:
        while self._heap:
            at_ms, _, callback = heapq.heappop(self._heap)
            self.now_ms = at_ms
            callback(at_ms)


@dataclass
class CanonicalResult:
    system: SafeDatabaseSystem
    scenario: dict[str, Any]
    performance: dict[str, Any]
    recovery_time_ms: int


def _commit_and_deliver(
    scheduler: VirtualScheduler,
    system: SafeDatabaseSystem,
    txn_id: str,
    commit_at_ms: int,
    deliver_at_ms: int,
) -> None:
    def commit(at_ms: int) -> None:
        outcome = system.commit_transaction(txn_id, at_ms)
        scheduler.schedule(
            deliver_at_ms,
            lambda settle_at, result_id=outcome.result_id: system.deliver_outcome(result_id, settle_at),
        )

    scheduler.schedule(commit_at_ms, commit)


def run_canonical(
    trace_path: Optional[str] = None,
    scenario_path: Optional[str] = None,
    limits: Optional[ResourceLimits] = None,
    include_performance: bool = True,
) -> CanonicalResult:
    scenario = load_canonical_scenario(scenario_path)
    system = SafeDatabaseSystem(limits=limits, trace_path=trace_path)
    scheduler = VirtualScheduler()
    schedule = scheduler.schedule

    warm_route = system.topology.route_write("warm-pool-a", "tenant-a", 600)
    for _ in range(8):
        system.pool("pool-a").create_lease(600, warm_route)

    system.execute_read(
        "RB-WARM-000", "pool-b", 500,
        preference="replica", preferred_node_id="db-r1", key="warm-balance",
    )

    schedule(700, lambda at: system.execute_read(
        "RB-001", "pool-b", at, preference="replica", preferred_node_id="db-r1", key="balance:b",
    ))

    schedule(800, lambda at: system.begin_transaction("TX-A1", "pool-a", at))
    schedule(810, lambda at: system.set_variable("TX-A1", "session_token", "tenant-a-old-token", at))
    schedule(815, lambda at: system.set_variable("TX-A1", "temp_workspace", "/tmp/tenant-a-old", at))
    schedule(820, lambda at: system.prepare_statement(
        "TX-A1", "PS-A1-HANDLE", "upsert_account",
        "UPDATE accounts SET balance = balance + ? WHERE tenant_id = ? AND account = ?",
        at, parameter_count=3,
    ))
    schedule(825, lambda at: system.execute_prepared(
        "TX-A1", "PS-A1-HANDLE", at, ["100", "tenant-a", "acct-1"],
    ))
    schedule(830, lambda at: system.add_write("TX-A1", "A1-WRITE", "acct-1", 100, at))

    schedule(850, lambda at: system.begin_transaction("TX-A2", "pool-a", at))
    schedule(860, lambda at: system.set_variable("TX-A2", "temp_workspace", "/tmp/tenant-a-half", at))
    schedule(865, lambda at: system.prepare_statement(
        "TX-A2", "PS-A2-HANDLE", "insert_event",
        "INSERT INTO events(tenant_id, payload) VALUES (?, ?)",
        at, parameter_count=2,
    ))
    schedule(870, lambda at: system.execute_prepared(
        "TX-A2", "PS-A2-HANDLE", at, ["tenant-a", "half-complete"],
    ))
    schedule(875, lambda at: system.add_write("TX-A2", "A2-HALF-WRITE", "acct-2", 200, at))

    schedule(900, lambda at: system.begin_transaction("TX-A0", "pool-a", at))
    schedule(910, lambda at: system.add_write("TX-A0", "A0-WRITE", "acct-0", 50, at))
    _commit_and_deliver(scheduler, system, "TX-A0", 920, 940)

    schedule(950, lambda at: system.shrink_pool("pool-a", 6, at))
    schedule(970, lambda at: system.commit_transaction("TX-A1", at))
    schedule(990, lambda at: system.attempt_release_slot("pool-a", 1, at))

    schedule(1000, lambda at: system.failover(at, "db-b"))

    schedule(1050, lambda at: system.request_reconnect(
        "RC-A-1", "tenant-a", "pool-a", at,
        old_token="pool-a:slot-1:inc-1", old_slot_id=1,
    ))
    schedule(1060, lambda at: system.complete_reconnect("RC-A-1", at))
    schedule(1070, lambda at: system.request_reconnect(
        "RC-A-2", "tenant-a", "pool-a", at,
        old_token="pool-a:slot-2:inc-2", old_slot_id=2,
    ))
    schedule(1080, lambda at: system.complete_reconnect("RC-A-2", at))
    schedule(1100, lambda at: system.execute_read(
        "RB-002", "pool-b", at, preference="replica", preferred_node_id="db-r1", key="balance:b",
    ))
    schedule(1110, lambda at: system.request_reconnect("RC-A-3", "tenant-a", "pool-a", at))
    schedule(1120, lambda at: system.complete_reconnect("RC-A-3", at))
    schedule(1130, lambda at: system.request_reconnect("RC-A-4", "tenant-a", "pool-a", at))
    schedule(1140, lambda at: system.complete_reconnect("RC-A-4", at))

    def recover(at_ms: int) -> None:
        records = system.recover_pending(1000, at_ms, 1250)
        for record in records:
            scheduler.schedule(
                1250,
                lambda settle_at, outcome_id=record.outcome_id: system.deliver_outcome(
                    outcome_id, settle_at, recovered=True
                ),
            )

    schedule(1200, recover)
    batch_specs = [
        ("TX-R1", 1300, 2200, 2230, "acct-r1", 10),
        ("TX-R2", 1301, 2250, 2280, "acct-r2", 20),
        ("TX-R3", 1302, 2300, 2330, "acct-r3", 30),
        ("TX-R4", 1303, 2350, 2380, "acct-r4", 40),
    ]
    for txn_id, start_at, commit_at, deliver_at, account, amount in batch_specs:
        schedule(start_at, lambda at, txn_id=txn_id: system.begin_transaction(txn_id, "pool-a", at))
        schedule(start_at + 5, lambda at, txn_id=txn_id, account=account, amount=amount:
                system.add_write(txn_id, f"{txn_id}-W", account, amount, at))
        _commit_and_deliver(scheduler, system, txn_id, commit_at, deliver_at)

    schedule(1350, lambda at: system.begin_transaction("TX-A3", "pool-a", at))

    def attempt_old_statement(at_ms: int) -> None:
        try:
            system.execute_prepared("TX-A3", "PS-A1-HANDLE", at_ms)
        except ProtocolError as exc:
            system.block(
                "CROSS_CONNECTION_PREPARED_STATEMENT_REUSE",
                at_ms,
                str(exc),
                exc.evidence,
            )

    schedule(1360, attempt_old_statement)
    schedule(1370, lambda at: system.prepare_statement(
        "TX-A3", "PS-A3-HANDLE", "upsert_account",
        "UPDATE accounts SET balance = balance + ? WHERE tenant_id = ? AND account = ?",
        at, parameter_count=3,
    ))
    schedule(1375, lambda at: system.execute_prepared(
        "TX-A3", "PS-A3-HANDLE", at, ["300", "tenant-a", "acct-3"],
    ))
    schedule(1380, lambda at: system.add_write("TX-A3", "A3-WRITE", "acct-3", 300, at))
    schedule(1390, lambda at: system.set_variable("TX-A3", "session_token", "tenant-a-new-generation", at))

    schedule(1500, lambda at: system.mark_old_node_recovering("db-a", at))
    old_commit_message = {
        "pool_name": "pool-a",
        "txn_id": "TX-A2",
        "slot_id": 2,
        "connection_token": "pool-a:slot-2:inc-2",
        "epoch": 1,
        "node_id": "db-a",
        "sent_at_ms": 1500,
    }
    schedule(1520, lambda at: system.handle_wire_commit(old_commit_message, at))
    schedule(1600, lambda at: system.execute_read(
        "RB-003", "pool-b", at, preference="replica", preferred_node_id="db-r1", key="balance:b",
    ))

    late_result = WireResult(
        result_id="RES-TX-A1-COMMIT",
        txn_id="TX-A1",
        slot_id=1,
        connection_token="pool-a:slot-1:inc-1",
        epoch=1,
        outcome="COMMIT",
        sent_at_ms=980,
        source_node="db-a",
    )
    schedule(1700, lambda at: system.handle_wire_result(late_result, at))
    schedule(1800, lambda at: system.execute_read(
        "READ-STALE-A", "pool-a", at,
        preference="primary", preferred_node_id="db-a", key="balance:a-stale",
    ))
    _commit_and_deliver(scheduler, system, "TX-A3", 1850, 1900)
    schedule(2000, lambda at: system.execute_read(
        "RB-004", "pool-b", at, preference="replica", preferred_node_id="db-r1", key="balance:b",
    ))
    schedule(2400, lambda at: system.execute_read(
        "RB-005", "pool-b", at, preference="replica", preferred_node_id="db-r1", key="balance:b",
    ))

    scheduler.run()

    performance = paired_performance(
        seed=int(scenario.get("seed", 79648)),
        duration_ms=int(scenario.get("slo", {}).get("workload_duration_ms", 60_000)),
    )
    recovery_times = [record.completed_at_ms for record in system.recoveries]
    recovery_complete = max(recovery_times, default=1000)
    failover_at = int(scenario.get("topology", {}).get("failover_at_ms", 1000))
    recovery_time_ms = max(0, recovery_complete - failover_at)

    return CanonicalResult(
        system=system,
        scenario=scenario,
        performance=performance,
        recovery_time_ms=recovery_time_ms,
    )


def _memory_transaction(index: int) -> Transaction:
    token = f"pressure-conn:{index % 2}"
    return Transaction(
        txn_id=f"TX-MEM-{index:02d}",
        tenant_id="tenant-pressure",
        pool_name="pressure",
        slot_id=index % 4 + 1,
        connection_token=token,
        node_id="db-b",
        epoch=2,
        created_at_ms=100 + index,
    )


def run_memory_pressure(scenario_path: Optional[str] = None) -> dict[str, Any]:
    scenario = load_memory_scenario(scenario_path)
    limits = resource_limits_from_scenario(scenario)
    system = SafeDatabaseSystem(limits=limits)
    pool = ConnectionPool("pressure", "tenant-pressure", limits)
    system.pools["pressure"] = pool
    route = Topology().route_write("memory-flood", "tenant-pressure", 0)

    flood: list[dict[str, Any]] = []

    def attempt(resource: str, label: str, callback: Callable[[], Any]) -> None:
        try:
            value = callback()
            flood.append({"resource": resource, "label": label, "ok": True, "detail": str(value)[:120]})
        except (CapacityExceeded, ValidatorError) as exc:
            flood.append({
                "resource": resource,
                "label": label,
                "ok": False,
                "error_type": type(exc).__name__,
                "code": getattr(exc, "code", getattr(exc, "resource", "CAPACITY")),
                "message": str(exc),
            })

    for index in range(4):
        attempt("connections:pressure", f"open-connection-{index + 1}", lambda i=index: pool.create_lease(100 + i, route))
    extra_lease = ConnectionLease(
        token="pressure:slot-9:inc-9", slot_id=9, pool_name="pressure",
        tenant_id="tenant-pressure", node_id="db-b", epoch=2, created_at_ms=200, last_used_at_ms=200,
    )
    attempt(
        "connections:pressure", "open-connection-5-registry-cap",
        lambda: pool.connections.add(extra_lease.token, extra_lease),
    )

    session = SessionState(
        connection_token="pressure-conn:0", tenant_id="tenant-pressure", created_at_ms=100,
    )
    system.session_manager.sessions.add(session.connection_token, session)
    for index in range(6):
        statement = PreparedStatement(
            key=f"ps:pressure-conn:0:PS-MEM-{index}",
            handle=f"PS-MEM-{index}",
            name=f"stmt_{index}",
            sql="SELECT 1",
            tenant_id="tenant-pressure",
            connection_token="pressure-conn:0",
            slot_id=1,
            epoch=2,
            created_at_ms=100 + index,
        )
        attempt(
            "prepared_statements", f"prepare-{index + 1}",
            lambda stmt=statement, i=index: system.session_manager.statements.add(stmt.key, stmt),
        )
        session.statement_handles[statement.handle] = statement.key
    extra_statement = PreparedStatement(
        key="ps:pressure-conn:0:PS-MEM-7", handle="PS-MEM-7", name="stmt_7", sql="SELECT 1",
        tenant_id="tenant-pressure", connection_token="pressure-conn:0", slot_id=1, epoch=2, created_at_ms=200,
    )
    attempt("prepared_statements", "prepare-7-cap", lambda: system.session_manager.statements.add(extra_statement.key, extra_statement))

    for index in range(8):
        attempt("transactions", f"begin-transaction-{index + 1}", lambda i=index: system.transactions.add(f"TX-MEM-{i:02d}", _memory_transaction(i)))
    attempt("transactions", "begin-transaction-9-cap", lambda: system.transactions.add("TX-MEM-08", _memory_transaction(8)))

    for index in range(3):
        ticket = WaitTicket(
            ticket_id=f"WAIT-MEM-{index}", pool_name="pressure", tenant_id="tenant-pressure",
            requested_at_ms=300 + index, deadline_ms=800 + index,
        )
        attempt("wait_queue:pressure", f"enqueue-wait-{index + 1}", lambda item=ticket: pool.wait_queue.put(item, key=item.ticket_id))
    extra_ticket = WaitTicket(
        ticket_id="WAIT-MEM-4", pool_name="pressure", tenant_id="tenant-pressure",
        requested_at_ms=400, deadline_ms=900,
    )
    attempt("wait_queue:pressure", "enqueue-wait-4-cap", lambda: pool.wait_queue.put(extra_ticket, key=extra_ticket.ticket_id))

    for index in range(2):
        reconnect = ReconnectAttempt(
            reconnect_id=f"RC-MEM-{index}", tenant_id="tenant-pressure", pool_name="pressure",
            requested_at_ms=500 + index, state=ReconnectState.QUEUED,
        )
        attempt("reconnect_queue", f"enqueue-reconnect-{index + 1}", lambda item=reconnect: system.reconnect_queue.put(item, key=item.reconnect_id))
    extra_reconnect = ReconnectAttempt(
        reconnect_id="RC-MEM-2", tenant_id="tenant-pressure", pool_name="pressure",
        requested_at_ms=600, state=ReconnectState.QUEUED,
    )
    attempt("reconnect_queue", "enqueue-reconnect-3-cap", lambda: system.reconnect_queue.put(extra_reconnect, key=extra_reconnect.reconnect_id))

    rejection_resources = sorted({item["resource"] for item in flood if not item["ok"]})
    memory = system.memory_snapshot()
    return {
        "scenario": scenario,
        "flood": flood,
        "rejection_resources": rejection_resources,
        "memory": memory,
        "expected_rejection_resources": scenario.get("expected_rejection_resources", []),
        "cap_reproduction_ok": set(scenario.get("expected_rejection_resources", [])) <= set(rejection_resources),
    }
