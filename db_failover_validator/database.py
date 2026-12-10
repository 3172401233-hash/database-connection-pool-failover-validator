"""Deterministic durable commit log and effect ledger."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from .bounded import BoundedRegistry
from .model import ResourceLimits, WriteEffect


@dataclass
class CommitRecord:
    txn_id: str
    idempotency_key: str
    node_id: str
    epoch: int
    decision_at_ms: int
    outcome: str
    effect_keys: list[str] = field(default_factory=list)
    applied: bool = False

    def memory_bytes(self) -> int:
        return 224 + sum(len(key) * 2 for key in self.effect_keys) + len(self.txn_id) * 2


class DurableDatabase:
    """A small WAL/state ledger that makes commit recovery decidable."""

    def __init__(self, limits: ResourceLimits):
        self.limits = limits
        self.wal = BoundedRegistry(
            "durable_wal",
            limits.wal_entries,
            limits.wal_bytes,
        )
        self.balances: dict[tuple[str, str], int] = {}
        self.committed_versions = 0
        self.applied_txn_ids: list[str] = []
        self.duplicate_commit_records = 0

    def append_commit(
        self,
        txn_id: str,
        idempotency_key: str,
        node_id: str,
        epoch: int,
        at_ms: int,
        effects: list[WriteEffect],
    ) -> CommitRecord:
        existing = self.wal.get(txn_id)
        if isinstance(existing, CommitRecord):
            self.duplicate_commit_records += 1
            return existing

        record = CommitRecord(
            txn_id=txn_id,
            idempotency_key=idempotency_key,
            node_id=node_id,
            epoch=epoch,
            decision_at_ms=at_ms,
            outcome="COMMIT",
            effect_keys=[effect.key for effect in effects],
            applied=True,
        )
        self.wal.add(txn_id, record)
        for effect in effects:
            account_key = (effect.tenant_id, effect.account)
            self.balances[account_key] = self.balances.get(account_key, 0) + effect.amount
        self.committed_versions += 1
        self.applied_txn_ids.append(txn_id)
        return record

    def find_commit(self, txn_id: str) -> Optional[CommitRecord]:
        record = self.wal.get(txn_id)
        return record if isinstance(record, CommitRecord) else None

    def read_balance(self, tenant_id: str, account: str) -> int:
        return self.balances.get((tenant_id, account), 0)

    def snapshot(self) -> dict:
        return {
            "wal": self.wal.snapshot(),
            "committed_versions": self.committed_versions,
            "applied_transactions": list(self.applied_txn_ids),
            "balances": {f"{tenant}/{account}": value for (tenant, account), value in sorted(self.balances.items())},
            "duplicate_commit_records": self.duplicate_commit_records,
        }
