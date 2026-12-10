"""Primary/replica topology, epoch fencing and read routing."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

from .errors import RoutingError
from .model import Node, NodeHealth, NodeRole, RouteDecision


@dataclass
class Topology:
    epoch: int = 1
    primary_id: str = "db-a"
    nodes: dict[str, Node] = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self.nodes is None:
            self.nodes = {
                "db-a": Node(
                    "db-a", NodeRole.PRIMARY, NodeHealth.HEALTHY, 1,
                    "db-a:5432", leader_epoch=1, data_version=100, lag_ms=0,
                ),
                "db-b": Node(
                    "db-b", NodeRole.REPLICA, NodeHealth.HEALTHY, 1,
                    "db-b:5432", leader_epoch=1, data_version=100, lag_ms=0,
                ),
                "db-r1": Node(
                    "db-r1", NodeRole.REPLICA, NodeHealth.HEALTHY, 1,
                    "db-r1:5432", leader_epoch=1, data_version=100, lag_ms=0,
                ),
            }

    @property
    def primary(self) -> Node:
        return self.nodes[self.primary_id]

    def failover(self, new_primary_id: str, at_ms: int) -> tuple[Node, Node]:
        old_primary = self.nodes[self.primary_id]
        if new_primary_id not in self.nodes:
            raise RoutingError("UNKNOWN_NEW_PRIMARY", f"unknown node {new_primary_id}")
        if new_primary_id == self.primary_id:
            raise RoutingError("FAILOVER_TO_SAME_PRIMARY", "failover requires a different primary")

        self.epoch += 1
        old_primary.role = NodeRole.FENCED
        old_primary.health = NodeHealth.FENCED
        old_primary.leader_epoch = self.epoch
        old_primary.lag_ms = 10_000

        new_primary = self.nodes[new_primary_id]
        new_primary.role = NodeRole.PRIMARY
        new_primary.health = NodeHealth.HEALTHY
        new_primary.epoch = self.epoch
        new_primary.leader_epoch = self.epoch
        new_primary.lag_ms = 0
        new_primary.data_version = old_primary.data_version + 1

        for node_id, node in self.nodes.items():
            if node_id in (old_primary.node_id, new_primary_id):
                continue
            node.leader_epoch = self.epoch
            if node.health == NodeHealth.HEALTHY:
                node.lag_ms = min(node.lag_ms, 12)

        self.primary_id = new_primary_id
        return old_primary, new_primary

    def mark_recovering(self, node_id: str) -> Node:
        node = self.nodes[node_id]
        node.health = NodeHealth.RECOVERING
        node.role = NodeRole.REPLICA
        node.lag_ms = 5_000
        return node

    def catch_up(self, node_id: str, data_version: int) -> Node:
        node = self.nodes[node_id]
        node.health = NodeHealth.HEALTHY
        node.role = NodeRole.REPLICA
        node.leader_epoch = self.epoch
        node.lag_ms = 0
        node.data_version = data_version
        return node

    def authorize_read(self, node_id: str, max_lag_ms: int = 200) -> bool:
        node = self.nodes.get(node_id)
        return bool(node and node.serves_read(self.epoch, max_lag_ms))

    def route_write(self, request_id: str, tenant_id: str, at_ms: int) -> RouteDecision:
        node = self.primary
        if not node.serves_read(self.epoch) or node.role != NodeRole.PRIMARY:
            raise RoutingError("NO_HEALTHY_PRIMARY", f"primary {node.node_id} is not serving")
        return RouteDecision(
            request_id=request_id,
            tenant_id=tenant_id,
            read_only=False,
            node_id=node.node_id,
            epoch=self.epoch,
            at_ms=at_ms,
            reason="current_primary_generation",
            preference="write",
        )

    def route_read(
        self,
        request_id: str,
        tenant_id: str,
        at_ms: int,
        preference: str = "primary",
        preferred_node_id: Optional[str] = None,
        max_lag_ms: int = 200,
    ) -> RouteDecision:
        if preferred_node_id is not None:
            node = self.nodes.get(preferred_node_id)
            if node is None:
                raise RoutingError("UNKNOWN_READ_NODE", f"unknown read node {preferred_node_id}")
            if not node.serves_read(self.epoch, max_lag_ms):
                raise RoutingError(
                    "READ_NODE_NOT_SERVING",
                    f"{preferred_node_id} cannot serve read in epoch {self.epoch}",
                    {"node": node.as_dict(), "preference": preference},
                )
            return RouteDecision(
                request_id=request_id, tenant_id=tenant_id, read_only=True,
                node_id=node.node_id, epoch=self.epoch, at_ms=at_ms,
                reason="explicit_healthy_read_route", preference=preference,
            )

        if preference == "replica":
            candidates = [
                node for node in self.nodes.values()
                if node.role == NodeRole.REPLICA and node.serves_read(self.epoch, max_lag_ms)
            ]
            candidates.sort(key=lambda node: (node.lag_ms, node.node_id))
            if not candidates:
                raise RoutingError("NO_HEALTHY_REPLICA", "no caught-up read replica")
            node = candidates[0]
            reason = "caught_up_replica"
        else:
            node = self.primary
            if not node.serves_read(self.epoch, max_lag_ms):
                raise RoutingError("NO_HEALTHY_READ_PRIMARY", "primary cannot serve reads")
            reason = "current_primary_read"

        return RouteDecision(
            request_id=request_id, tenant_id=tenant_id, read_only=True,
            node_id=node.node_id, epoch=self.epoch, at_ms=at_ms,
            reason=reason, preference=preference,
        )

    def snapshot(self) -> dict[str, Any]:
        return {
            "epoch": self.epoch,
            "primary_id": self.primary_id,
            "nodes": {node_id: node.as_dict() for node_id, node in self.nodes.items()},
        }
