import tempfile
import unittest
from pathlib import Path

from db_failover_validator.controller import SafeDatabaseSystem
from db_failover_validator.errors import RoutingError
from db_failover_validator.topology import Topology


class TopologyRoutingTests(unittest.TestCase):
    def test_failover_fences_old_primary_and_routes_writes_to_new(self) -> None:
        topology = Topology()
        decision = topology.route_write("req-1", "tenant-a", 100)
        self.assertEqual((decision.node_id, decision.epoch), ("db-a", 1))

        old, new = topology.failover("db-b", 1000)
        self.assertEqual(old.node_id, "db-a")
        self.assertEqual(new.node_id, "db-b")
        self.assertEqual(topology.epoch, 2)
        self.assertFalse(topology.authorize_read("db-a"))
        self.assertTrue(topology.authorize_read("db-b"))

        write = topology.route_write("req-2", "tenant-a", 1001)
        self.assertEqual((write.node_id, write.epoch), ("db-b", 2))
        replica_read = topology.route_read("req-3", "tenant-b", 1002, preference="replica")
        self.assertEqual(replica_read.node_id, "db-r1")

        with self.assertRaises(RoutingError):
            topology.route_read(
                "req-4", "tenant-a", 1003, preferred_node_id="db-a"
            )

    def test_recovered_old_primary_is_not_readable_until_caught_up(self) -> None:
        topology = Topology()
        topology.failover("db-b", 1000)
        topology.mark_recovering("db-a")
        self.assertFalse(topology.authorize_read("db-a"))
        topology.catch_up("db-a", topology.nodes["db-b"].data_version)
        self.assertTrue(topology.authorize_read("db-a"))


class SafeReadRoutingTests(unittest.TestCase):
    def test_stale_read_is_rejected_and_rerouted_without_touching_old_node(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            trace = str(Path(directory) / "trace.jsonl")
            system = SafeDatabaseSystem(trace_path=trace)
            system.failover(1000, "db-b")
            observation = system.execute_read(
                "READ-STALE", "pool-a", 1800,
                preferred_node_id="db-a", key="balance",
            )
            self.assertTrue(observation["rerouted"])
            self.assertEqual(observation["requested_node_id"], "db-a")
            self.assertEqual(observation["route_node_id"], "db-b")
            self.assertEqual(observation["actual_node_id"], "db-b")
            codes = {record["code"] for record in system.blocked}
            self.assertIn("READ_FENCED_INSTANCE_REJECTED", codes)
            self.assertEqual(system.audit(), [])


if __name__ == "__main__":
    unittest.main()
