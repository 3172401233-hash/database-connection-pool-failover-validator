"""Deliberately unsafe legacy controller used as a detection control.

This model is not the reference implementation.  It reproduces the exact
race classes in the prompt: slot-ID reuse without incarnation tokens,
tenant-scoped session/statement reuse, shrink closing bound connections,
generation-less old commits, slot-based late result dispatch and stale reads.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

from .model import Violation


EXPECTED_NAIVE_KINDS = {
    "POOL_RELEASED_BOUND_TRANSACTION",
    "SESSION_STATE_CROSS_CONNECTION",
    "PREPARED_STATEMENT_CROSS_CONNECTION",
    "OLD_COMMIT_ON_FENCED_GENERATION",
    "CONNECTION_ID_REUSE_RESULT_MISROUTE",
    "DUPLICATE_COMMIT_OR_OUTCOME",
    "READ_SERVED_BY_WRONG_INSTANCE",
}


@dataclass
class NaiveRun:
    violations: list[Violation] = field(default_factory=list)
    timeline: list[dict[str, Any]] = field(default_factory=list)
    final_state: dict[str, Any] = field(default_factory=dict)

    @property
    def kinds(self) -> set[str]:
        return {violation.kind for violation in self.violations}

    def as_dict(self) -> dict[str, Any]:
        counts: dict[str, int] = {}
        for violation in self.violations:
            counts[violation.kind] = counts.get(violation.kind, 0) + 1
        return {
            "policy": "naive_legacy",
            "violation_count": len(self.violations),
            "violation_counts": counts,
            "expected_kinds": sorted(EXPECTED_NAIVE_KINDS),
            "detected_expected_kinds": sorted(self.kinds & EXPECTED_NAIVE_KINDS),
            "missing_expected_kinds": sorted(EXPECTED_NAIVE_KINDS - self.kinds),
            "control_reproduction_ok": EXPECTED_NAIVE_KINDS <= self.kinds,
            "violations": [violation.as_dict() for violation in self.violations],
            "timeline": self.timeline,
            "final_state": self.final_state,
        }


class NaiveFailoverController:
    def __init__(self) -> None:
        self.violations: list[Violation] = []
        self.timeline: list[dict[str, Any]] = []
        self.slot_current: dict[int, str] = {}
        self.connections: dict[str, dict[str, Any]] = {}
        self.tenant_sessions: dict[str, dict[str, Any]] = {}
        self.transactions: dict[str, dict[str, Any]] = {}
        self.results: dict[str, dict[str, Any]] = {}
        self.applied_commit_effects: list[str] = []
        self.current_primary = "db-a"
        self.epoch = 1

    def record(self, kind: str, at_ms: int, message: str, evidence: dict[str, Any] | None = None) -> None:
        violation = Violation(kind=kind, at_ms=at_ms, message=message, evidence=evidence or {})
        self.violations.append(violation)
        self.timeline.append({"t": at_ms, "code": kind, "message": message, "evidence": evidence or {}})

    def connect(self, connection_id: str, slot: int, tenant: str, node: str, epoch: int, at_ms: int) -> dict:
        connection = {
            "connection_id": connection_id,
            "slot_id": slot,
            "tenant_id": tenant,
            "node_id": node,
            "epoch": epoch,
            "closed": False,
            "created_at_ms": at_ms,
        }
        self.connections[connection_id] = connection
        self.slot_current[slot] = connection_id
        session = self.tenant_sessions.setdefault(
            tenant,
            {"variables": {}, "prepared_statements": {}},
        )
        return connection

    def begin(self, txn_id: str, connection_id: str, slot: int, tenant: str, at_ms: int) -> dict:
        txn = {
            "txn_id": txn_id,
            "tenant_id": tenant,
            "connection_id": connection_id,
            "slot_id": slot,
            "state": "active",
            "outcome_applications": 0,
            "commit_attempts": 0,
            "binding_history": [connection_id],
            "late_writes": [],
        }
        self.transactions[txn_id] = txn
        return txn

    def run(self) -> NaiveRun:
        tenant = "tenant-a"
        old_c1 = self.connect("C-01", 1, tenant, "db-a", 1, 600)
        old_session = self.tenant_sessions[tenant]
        old_session["variables"].update({"session_token": "old-tenant-token", "temp_workspace": "/tmp/old-a"})
        old_session["prepared_statements"]["PS-A1"] = {
            "handle": "PS-A1-HANDLE",
            "sql": "UPDATE accounts SET balance = balance + ? WHERE tenant=? AND account=?",
            "owner_connection": "C-01",
            "slot": 1,
        }
        txn_a1 = self.begin("TX-NA1", "C-01", 1, tenant, 800)
        txn_a1["writes"] = [{"op": "A1", "amount": 100}]

        old_c2 = self.connect("C-02", 2, tenant, "db-a", 1, 600)
        old_session["prepared_statements"]["PS-A2"] = {
            "handle": "PS-A2-HANDLE",
            "sql": "INSERT INTO events(tenant, payload) VALUES (?, ?)",
            "owner_connection": "C-02",
            "slot": 2,
        }
        txn_a2 = self.begin("TX-NA2", "C-02", 2, tenant, 850)
        txn_a2["writes"] = [{"op": "A2-half", "amount": 200, "uncommitted": True}]

        txn_a1["state"] = "commit_pending"
        self.results["RES-NA1"] = {
            "result_id": "RES-NA1", "txn_id": "TX-NA1", "slot_id": 1,
            "connection_id": "C-01", "outcome": "COMMIT", "sent": False,
        }

        # Pool shrink reaps a slot without checking the transaction/outbox.
        old_c1["closed"] = True
        self.record(
            "POOL_RELEASED_BOUND_TRANSACTION",
            990,
            "shrink closed C-01/slot-1 while TX-NA1 commit result was pending",
            {"slot_id": 1, "connection": old_c1, "txn": txn_a1, "result": "RES-NA1"},
        )

        # Primary switch changes the authoritative topology but the legacy
        # dispatcher/pool still trusts numeric slot and tenant caches.
        self.current_primary = "db-b"
        self.epoch = 2
        self.record(
            "PRIMARY_SWITCH_NAIVE_NO_FENCE",
            1000,
            "topology moved to db-b but old slot and tenant session caches remain authoritative",
            {"new_primary": "db-b", "epoch": 2},
        )

        # Concurrent reconnect reuses numeric slot 1 and the tenant session.
        new_c1 = self.connect("C-NEW-1", 1, tenant, "db-b", 2, 1060)
        new_txn = self.begin("TX-NA3", "C-NEW-1", 1, tenant, 1350)
        inherited_variables = dict(self.tenant_sessions[tenant]["variables"])
        inherited_ps = dict(self.tenant_sessions[tenant]["prepared_statements"])
        self.record(
            "SESSION_STATE_CROSS_CONNECTION",
            1360,
            "new C-NEW-1 reused tenant temp session variables from closed C-01",
            {"old_connection": "C-01", "new_connection": "C-NEW-1", "variables": inherited_variables},
        )
        self.record(
            "PREPARED_STATEMENT_CROSS_CONNECTION",
            1365,
            "new connection executed PS-A1 owned by C-01",
            {"statement": inherited_ps.get("PS-A1"), "new_connection": "C-NEW-1", "txn_id": "TX-NA3"},
        )

        # Old C-02 recovers and blindly continues its half transaction.
        txn_a2["commit_attempts"] += 1
        self.applied_commit_effects.append("TX-NA2:attempt-1")
        txn_a2["state"] = "committed_on_old_node"
        txn_a2["outcome_applications"] += 1
        self.results["RES-NA2-1"] = {"result_id": "RES-NA2-1", "txn_id": "TX-NA2", "outcome": "COMMIT"}
        self.record(
            "OLD_COMMIT_ON_FENCED_GENERATION",
            1520,
            "recovered C-02 submitted the half-finished TX-NA2 to fenced db-a",
            {"connection": old_c2, "txn": txn_a2, "node": "db-a", "epoch": 1},
        )
        txn_a2["commit_attempts"] += 1
        self.applied_commit_effects.append("TX-NA2:attempt-2")
        txn_a2["outcome_applications"] += 1
        self.results["RES-NA2-2"] = {"result_id": "RES-NA2-2", "txn_id": "TX-NA2", "outcome": "COMMIT"}
        self.record(
            "DUPLICATE_COMMIT_OR_OUTCOME",
            1530,
            "network retry committed TX-NA2 twice because no idempotency/generation barrier",
            {"txn_id": "TX-NA2", "applied_effects": list(self.applied_commit_effects), "results": ["RES-NA2-1", "RES-NA2-2"]},
        )

        # Late result for old slot 1 is dispatched by slot only and lands on
        # the transaction currently bound to the reused slot.
        late_result = self.results["RES-NA1"]
        current_connection_id = self.slot_current[1]
        current_txn_id = next(
            txn_id for txn_id, txn in self.transactions.items()
            if txn["slot_id"] == 1 and txn["connection_id"] == current_connection_id
        )
        new_txn["late_writes"].append(late_result["result_id"])
        new_txn["outcome_applications"] += 1
        new_txn["binding_history"].append(late_result["txn_id"])
        self.record(
            "CONNECTION_ID_REUSE_RESULT_MISROUTE",
            1700,
            "late RES-NA1 for TX-NA1 was written to current TX-NA3 on reused slot 1",
            {
                "late_result": late_result,
                "slot": 1,
                "current_connection": current_connection_id,
                "misrouted_txn": current_txn_id,
                "original_txn": "TX-NA1",
            },
        )

        # A stale read cache still points at the old primary.
        read_node = "db-a"
        self.record(
            "READ_SERVED_BY_WRONG_INSTANCE",
            1800,
            "read READ-STALE-NA was served by fenced old primary db-a",
            {"request_id": "READ-STALE-NA", "requested_node": read_node, "current_primary": self.current_primary},
        )

        final_state = {
            "slot_current": dict(self.slot_current),
            "connections": self.connections,
            "tenant_session": self.tenant_sessions[tenant],
            "transactions": self.transactions,
            "results": self.results,
            "applied_commit_effects": self.applied_commit_effects,
        }
        return NaiveRun(violations=list(self.violations), timeline=list(self.timeline), final_state=final_state)


def run_naive_control() -> dict[str, Any]:
    return NaiveFailoverController().run().as_dict()
