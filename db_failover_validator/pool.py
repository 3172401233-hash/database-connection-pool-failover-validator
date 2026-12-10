"""Tenant connection pools with unique incarnations and shrink fencing."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from .bounded import BoundedQueue, BoundedRegistry
from .errors import ConnectionBoundError
from .model import (
    ConnectionLease,
    ConnectionState,
    ResourceLimits,
    RouteDecision,
    WaitTicket,
)


@dataclass
class ShrinkResult:
    requested_target: int
    closed: list[ConnectionLease] = field(default_factory=list)
    deferred_active: list[ConnectionLease] = field(default_factory=list)
    blocked_releases: list[dict] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {
            "requested_target": self.requested_target,
            "closed": [lease.as_dict() for lease in self.closed],
            "deferred_active": [lease.as_dict() for lease in self.deferred_active],
            "blocked_releases": list(self.blocked_releases),
            "closed_count": len(self.closed),
            "deferred_count": len(self.deferred_active),
        }


class ConnectionPool:
    """A bounded pool for one tenant/service class.

    Numeric slot IDs may be reused, but every lease has a globally unique
    token.  Shrink never closes a lease that still owns a transaction or an
    undelivered outcome.
    """

    def __init__(self, name: str, tenant_id: str, limits: ResourceLimits, max_connections: Optional[int] = None):
        self.name = name
        self.tenant_id = tenant_id
        self.limits = limits
        self.max_connections = max_connections or limits.max_connections_per_pool
        self.connections = BoundedRegistry(
            f"connections:{name}",
            self.max_connections,
            limits.connection_bytes,
        )
        self.wait_queue = BoundedQueue(
            f"wait_queue:{name}",
            limits.max_wait_queue,
            limits.wait_bytes,
        )
        self.slot_tokens: dict[int, str] = {}
        self.free_slots: list[int] = list(range(1, self.max_connections + 1))
        self.incarnation_seq = 0
        self.shrink_target: Optional[int] = None
        self.created_count = 0
        self.closed_count = 0
        self.shrink_closed_count = 0
        self.blocked_release_count = 0

    def _allocate_slot(self) -> int:
        if not self.free_slots:
            raise ConnectionBoundError(
                "NO_FREE_SLOT",
                f"pool {self.name} has no free slot despite registry capacity",
            )
        slot = min(self.free_slots)
        self.free_slots.remove(slot)
        return slot

    def create_lease(self, at_ms: int, route: RouteDecision) -> ConnectionLease:
        slot_id = self._allocate_slot()
        self.incarnation_seq += 1
        token = f"{self.name}:slot-{slot_id}:inc-{self.incarnation_seq}"
        lease = ConnectionLease(
            token=token,
            slot_id=slot_id,
            pool_name=self.name,
            tenant_id=self.tenant_id,
            node_id=route.node_id,
            epoch=route.epoch,
            created_at_ms=at_ms,
            last_used_at_ms=at_ms,
            state=ConnectionState.IDLE,
        )
        self.connections.add(token, lease)
        self.slot_tokens[slot_id] = token
        self.created_count += 1
        return lease

    def get(self, token: str) -> Optional[ConnectionLease]:
        lease = self.connections.get(token)
        return lease if isinstance(lease, ConnectionLease) else None

    def get_by_slot(self, slot_id: int) -> Optional[ConnectionLease]:
        token = self.slot_tokens.get(slot_id)
        return self.get(token) if token else None

    def current_token_for_slot(self, slot_id: int) -> Optional[str]:
        return self.slot_tokens.get(slot_id)

    def acquire_idle(self, route: RouteDecision, at_ms: int) -> Optional[ConnectionLease]:
        candidates = [
            lease for lease in self.connections.values()
            if lease.state == ConnectionState.IDLE
            and lease.node_id == route.node_id
            and lease.epoch == route.epoch
            and lease.active_txn_id is None
        ]
        if not candidates:
            return None
        candidates.sort(key=lambda lease: (lease.last_used_at_ms, lease.token))
        lease = candidates[0]
        lease.state = ConnectionState.CHECKED_OUT
        lease.last_used_at_ms = at_ms
        return lease

    def checkout(self, route: RouteDecision, at_ms: int) -> ConnectionLease:
        lease = self.acquire_idle(route, at_ms)
        if lease is None:
            if len(self.connections) >= self.max_connections:
                ticket = WaitTicket(
                    ticket_id=f"WAIT-{self.name}-{self.wait_queue.enqueued + 1}",
                    pool_name=self.name,
                    tenant_id=self.tenant_id,
                    requested_at_ms=at_ms,
                    deadline_ms=at_ms + 5_000,
                )
                self.wait_queue.put(ticket)
                raise ConnectionBoundError(
                    "POOL_EXHAUSTED",
                    f"pool {self.name} is at {self.max_connections} connections",
                    {"ticket": ticket.as_dict() if hasattr(ticket, "as_dict") else None},
                )
            lease = self.create_lease(at_ms, route)
            lease.state = ConnectionState.CHECKED_OUT
        return lease

    def bind_transaction(self, lease: ConnectionLease, txn_id: str, at_ms: int) -> None:
        if lease.active_txn_id is not None and lease.active_txn_id != txn_id:
            raise ConnectionBoundError(
                "CONNECTION_ALREADY_BOUND",
                f"{lease.token} is already bound to {lease.active_txn_id}",
            )
        lease.active_txn_id = txn_id
        lease.state = ConnectionState.ACTIVE_TX
        lease.last_used_at_ms = at_ms

    def mark_commit_pending(self, lease: ConnectionLease) -> None:
        if lease.active_txn_id is None:
            raise ConnectionBoundError("UNBOUND_COMMIT", "commit requires a transaction binding")
        lease.state = ConnectionState.COMMIT_PENDING

    def mark_result_pending(self, lease: ConnectionLease) -> None:
        lease.state = ConnectionState.RESULT_PENDING

    def close_lease(self, lease: ConnectionLease, at_ms: int, reason: str) -> None:
        lease.state = ConnectionState.CLOSED
        lease.close_reason = reason
        lease.last_used_at_ms = at_ms
        self.connections.remove(lease.token)
        if self.slot_tokens.get(lease.slot_id) == lease.token:
            self.slot_tokens.pop(lease.slot_id, None)
        if lease.slot_id not in self.free_slots:
            self.free_slots.append(lease.slot_id)
        self.closed_count += 1

    def release_binding(self, lease: ConnectionLease, at_ms: int) -> str:
        """Clear a transaction binding and decide whether to reuse/close."""
        lease.active_txn_id = None
        lease.last_used_at_ms = at_ms
        if lease.state == ConnectionState.FENCED:
            self.close_lease(lease, at_ms, "fenced_generation_drained")
            return "closed_fenced"
        if lease.shrink_eviction_requested or (
            self.shrink_target is not None and len(self.connections) > self.shrink_target
        ):
            self.close_lease(lease, at_ms, "shrink_after_transaction_terminal")
            self.shrink_closed_count += 1
            return "closed_shrink"
        lease.state = ConnectionState.IDLE
        return "returned_idle"

    def fence_generation(
        self, old_epoch: int, at_ms: int, node_id: Optional[str] = None
    ) -> list[ConnectionLease]:
        fenced: list[ConnectionLease] = []
        for lease in self.connections.values():
            if lease.epoch != old_epoch or lease.state == ConnectionState.CLOSED:
                continue
            if node_id is not None and lease.node_id != node_id:
                continue
            if lease.active_txn_id is None and lease.state in (
                ConnectionState.IDLE,
                ConnectionState.CHECKED_OUT,
            ):
                self.close_lease(lease, at_ms, "fenced_idle_generation")
            else:
                lease.state = ConnectionState.FENCED
                fenced.append(lease)
        return fenced

    def shrink(self, target_total: int, at_ms: int) -> ShrinkResult:
        result = ShrinkResult(requested_target=target_total)
        self.shrink_target = target_total
        idle = [
            lease for lease in self.connections.values()
            if lease.active_txn_id is None and lease.state == ConnectionState.IDLE
        ]
        idle.sort(key=lambda lease: (lease.last_used_at_ms, lease.token))
        excess = max(0, len(self.connections) - target_total)
        for lease in idle[:excess]:
            self.close_lease(lease, at_ms, "pool_shrink_idle")
            self.shrink_closed_count += 1
            result.closed.append(lease)

        if len(self.connections) > target_total:
            for lease in self.connections.values():
                if lease.active_txn_id is not None:
                    lease.shrink_eviction_requested = True
                    result.deferred_active.append(lease)
        return result

    def request_release_slot(self, slot_id: int, at_ms: int, reason: str = "pool_shrink") -> ConnectionLease:
        lease = self.get_by_slot(slot_id)
        if lease is None:
            raise ConnectionBoundError("SLOT_NOT_FOUND", f"pool {self.name} has no slot {slot_id}")
        if lease.active_txn_id is not None or lease.state in (
            ConnectionState.ACTIVE_TX,
            ConnectionState.COMMIT_PENDING,
            ConnectionState.RESULT_PENDING,
            ConnectionState.CHECKED_OUT,
            ConnectionState.FENCED,
        ):
            self.blocked_release_count += 1
            raise ConnectionBoundError(
                "POOL_RELEASE_BOUND_TX",
                f"refusing to release {lease.token} while {lease.active_txn_id or lease.state.value} is active",
                {"slot_id": slot_id, "token": lease.token, "state": lease.state.value},
            )
        self.close_lease(lease, at_ms, reason)
        self.shrink_closed_count += 1
        return lease

    def snapshot(self) -> dict:
        return {
            "name": self.name,
            "tenant_id": self.tenant_id,
            "max_connections": self.max_connections,
            "current_connections": len(self.connections),
            "slot_tokens": dict(self.slot_tokens),
            "free_slots": sorted(self.free_slots),
            "shrink_target": self.shrink_target,
            "created_count": self.created_count,
            "closed_count": self.closed_count,
            "shrink_closed_count": self.shrink_closed_count,
            "blocked_release_count": self.blocked_release_count,
            "connections": self.connections.snapshot(),
            "wait_queue": self.wait_queue.snapshot(),
        }
