import unittest

from db_failover_validator.errors import ConnectionBoundError
from db_failover_validator.model import ConnectionState, ResourceLimits
from db_failover_validator.pool import ConnectionPool
from db_failover_validator.topology import Topology


class PoolShrinkTests(unittest.TestCase):
    def setUp(self) -> None:
        self.limits = ResourceLimits(max_connections_per_pool=6)
        self.pool = ConnectionPool("pool-shrink", "tenant-a", self.limits, max_connections=6)
        self.route = Topology().route_write("shrink-test", "tenant-a", 0)

    def test_shrink_closes_only_idle_connections(self) -> None:
        leases = [self.pool.create_lease(100 + index, self.route) for index in range(5)]
        bound = leases[0]
        self.pool.bind_transaction(bound, "TX-BOUND", 120)
        self.pool.mark_result_pending(bound)

        result = self.pool.shrink(target_total=2, at_ms=200)
        closed_tokens = {lease.token for lease in result.closed}
        self.assertNotIn(bound.token, closed_tokens)
        self.assertIn(bound.token, {lease.token for lease in self.pool.connections.values()})
        self.assertEqual(bound.state, ConnectionState.RESULT_PENDING)
        self.assertGreaterEqual(len(result.closed), 1)

        with self.assertRaises(ConnectionBoundError) as context:
            self.pool.request_release_slot(bound.slot_id, 210)
        self.assertEqual(context.exception.code, "POOL_RELEASE_BOUND_TX")
        self.assertEqual(self.pool.blocked_release_count, 1)
        self.assertIn(bound.token, self.pool.slot_tokens.values())

    def test_active_connection_closes_after_terminal_binding_when_shrink_pending(self) -> None:
        leases = [self.pool.create_lease(100 + index, self.route) for index in range(3)]
        bound = leases[0]
        self.pool.bind_transaction(bound, "TX-LATE", 120)

        result = self.pool.shrink(target_total=0, at_ms=200)
        self.assertIn(bound, result.deferred_active)
        self.assertTrue(bound.shrink_eviction_requested)

        status = self.pool.release_binding(bound, 210)
        self.assertEqual(status, "closed_shrink")
        self.assertNotIn(bound.token, self.pool.connections)
        self.assertNotIn(bound.slot_id, self.pool.slot_tokens)

    def test_idle_slot_can_be_released_directly(self) -> None:
        lease = self.pool.create_lease(100, self.route)
        released = self.pool.request_release_slot(lease.slot_id, 110, "test-shrink")
        self.assertEqual(released.token, lease.token)
        self.assertEqual(len(self.pool.connections), 0)
        self.assertIn(lease.slot_id, self.pool.free_slots)

    def test_wait_queue_is_bounded(self) -> None:
        from db_failover_validator.model import WaitTicket
        from db_failover_validator.errors import CapacityExceeded

        self.pool.wait_queue.max_entries = 1
        ticket = WaitTicket("W1", self.pool.name, "tenant-a", 0, 10)
        self.pool.wait_queue.put(ticket, key="W1")
        with self.assertRaises(CapacityExceeded):
            self.pool.wait_queue.put(WaitTicket("W2", self.pool.name, "tenant-a", 0, 10), key="W2")


if __name__ == "__main__":
    unittest.main()
