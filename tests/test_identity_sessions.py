import unittest

from db_failover_validator.errors import ProtocolError
from db_failover_validator.model import ResourceLimits
from db_failover_validator.pool import ConnectionPool
from db_failover_validator.sessions import SessionManager
from db_failover_validator.topology import Topology


class ConnectionIdentityTests(unittest.TestCase):
    def test_slot_id_reuse_has_unique_incarnation_token(self) -> None:
        limits = ResourceLimits(max_connections_per_pool=4)
        pool = ConnectionPool("pool-test", "tenant-a", limits, max_connections=4)
        route = Topology().route_write("test", "tenant-a", 0)
        first = pool.create_lease(100, route)
        self.assertEqual(first.slot_id, 1)
        self.assertTrue(first.token.endswith("inc-1"))
        pool.close_lease(first, 110, "test_close")

        second = pool.create_lease(120, route)
        self.assertEqual(second.slot_id, first.slot_id)
        self.assertNotEqual(second.token, first.token)
        self.assertEqual(pool.current_token_for_slot(1), second.token)
        self.assertIsNone(pool.get(first.token))

    def test_session_variables_and_statements_are_connection_scoped(self) -> None:
        limits = ResourceLimits(max_session_variables=2, max_variable_bytes=1024)
        sessions = SessionManager(limits)
        topology = Topology()
        route = topology.route_write("session-test", "tenant-a", 0)
        pool = ConnectionPool("pool-session", "tenant-a", limits, max_connections=4)
        first = pool.create_lease(0, route)
        second = pool.create_lease(1, route)
        session_a = sessions.create_session(first, 0)
        session_b = sessions.create_session(second, 1)

        sessions.set_variable(session_a, "session_token", "old")
        statement_a = sessions.prepare(
            session_a, first, "PS-OLD", "old_stmt", "SELECT 1", 0, parameter_count=1
        )
        self.assertEqual(statement_a.connection_token, first.token)
        self.assertEqual(sessions.resolve(session_a, "PS-OLD").key, statement_a.key)

        with self.assertRaises(ProtocolError):
            sessions.resolve(session_b, "PS-OLD")

        session_b.statement_handles["PS-OLD"] = statement_a.key
        with self.assertRaises(ProtocolError):
            sessions.resolve(session_b, "PS-OLD")

        sessions.close_session(first.token)
        self.assertIsNone(sessions.sessions.get(first.token))
        self.assertIsNone(sessions.statements.get(statement_a.key))

    def test_session_variable_entry_cap(self) -> None:
        limits = ResourceLimits(max_session_variables=1)
        sessions = SessionManager(limits)
        topology = Topology()
        route = topology.route_write("var-test", "tenant-a", 0)
        pool = ConnectionPool("pool-vars", "tenant-a", limits, max_connections=2)
        lease = pool.create_lease(0, route)
        session = sessions.create_session(lease, 0)
        sessions.set_variable(session, "a", "1")
        with self.assertRaises(Exception):
            sessions.set_variable(session, "b", "2")


if __name__ == "__main__":
    unittest.main()
