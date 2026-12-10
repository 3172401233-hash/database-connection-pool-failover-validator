import unittest

from db_failover_validator.controller import SafeDatabaseSystem
from db_failover_validator.model import TransactionState


class TransactionProtocolTests(unittest.TestCase):
    def test_commit_and_duplicate_delivery_apply_effect_once(self) -> None:
        system = SafeDatabaseSystem()
        txn = system.begin_transaction("TX-COMMIT", "pool-a", 100)
        system.set_variable("TX-COMMIT", "session_token", "value", 101)
        system.prepare_statement(
            "TX-COMMIT", "PS-1", "upsert", "UPDATE accounts SET balance = balance + ?", 102
        )
        system.add_write("TX-COMMIT", "op-1", "acct-1", 100, 103)
        outcome = system.commit_transaction("TX-COMMIT", 120)

        self.assertEqual(system.database.read_balance("tenant-a", "acct-1"), 100)
        system.deliver_outcome(outcome.result_id, 130)
        self.assertEqual(txn.state, TransactionState.COMMITTED)
        self.assertEqual(txn.outcome_applications, 1)

        system.deliver_outcome(outcome.result_id, 140)
        duplicate_commit = system.commit_transaction("TX-COMMIT", 150)
        self.assertIs(duplicate_commit, outcome)
        self.assertEqual(txn.outcome_applications, 1)
        self.assertEqual(txn.duplicate_outcome_requests, 1)
        self.assertEqual(system.database.applied_txn_ids.count("TX-COMMIT"), 1)
        self.assertEqual(outcome.delivered_count, 1)

    def test_client_rollback_discards_provisional_effect(self) -> None:
        system = SafeDatabaseSystem()
        system.begin_transaction("TX-ROLLBACK", "pool-a", 100)
        system.add_write("TX-ROLLBACK", "op-1", "acct-2", 250, 110)
        outcome = system.rollback_transaction("TX-ROLLBACK", 120)
        system.deliver_outcome(outcome.result_id, 130)
        txn = system.get_transaction("TX-ROLLBACK")
        self.assertEqual(txn.state, TransactionState.ROLLED_BACK)
        self.assertEqual(txn.outcome_applications, 1)
        self.assertEqual(system.database.read_balance("tenant-a", "acct-2"), 0)

    def test_pre_switch_committing_transaction_is_recovered_as_commit_once(self) -> None:
        system = SafeDatabaseSystem()
        txn = system.begin_transaction("TX-RECOVER-COMMIT", "pool-a", 900)
        system.add_write("TX-RECOVER-COMMIT", "op-1", "acct-rc", 100, 910)
        outcome = system.commit_transaction("TX-RECOVER-COMMIT", 950)

        system.failover(1000, "db-b")
        records = system.recover_pending(1000, 1100, 1200)
        self.assertEqual([record.txn_id for record in records], ["TX-RECOVER-COMMIT"])
        record = records[0]
        self.assertTrue(record.commit_record_found)
        self.assertEqual(record.action, "RECOVER_COMMIT_FROM_WAL")

        system.deliver_outcome(record.outcome_id, 1200, recovered=True)
        self.assertEqual(txn.state, TransactionState.RECOVERED_COMMIT)
        self.assertEqual(txn.outcome_applications, 1)
        self.assertEqual(system.database.read_balance("tenant-a", "acct-rc"), 100)
        self.assertIsNone(system.pool("pool-a").get(txn.connection_token))

    def test_pre_switch_active_transaction_is_recovered_as_rollback(self) -> None:
        system = SafeDatabaseSystem()
        txn = system.begin_transaction("TX-RECOVER-ROLLBACK", "pool-a", 900)
        system.add_write("TX-RECOVER-ROLLBACK", "op-1", "acct-rr", 200, 910)

        system.failover(1000, "db-b")
        records = system.recover_pending(1000, 1100, 1200)
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertFalse(record.commit_record_found)
        self.assertEqual(record.action, "ROLLBACK_UNCOMMITTED")

        system.deliver_outcome(record.outcome_id, 1200, recovered=True)
        self.assertEqual(txn.state, TransactionState.RECOVERED_ROLLBACK)
        self.assertEqual(txn.outcome_applications, 1)
        self.assertEqual(system.database.read_balance("tenant-a", "acct-rr"), 0)
        self.assertIsNone(system.pool("pool-a").get(txn.connection_token))

    def test_old_generation_commit_is_rejected_after_recovery(self) -> None:
        system = SafeDatabaseSystem()
        system.begin_transaction("TX-OLD", "pool-a", 800)
        system.failover(1000, "db-b")
        records = system.recover_pending(1000, 1100, 1200)
        system.deliver_outcome(records[0].outcome_id, 1200, recovered=True)

        response = system.handle_wire_commit(
            {
                "pool_name": "pool-a",
                "txn_id": "TX-OLD",
                "slot_id": 1,
                "connection_token": "pool-a:slot-1:inc-1",
                "epoch": 1,
                "node_id": "db-a",
            },
            1500,
        )
        self.assertFalse(response["accepted"])
        self.assertEqual(response["code"], "STALE_CONNECTION_GENERATION")
        self.assertEqual(system.audit(), [])


if __name__ == "__main__":
    unittest.main()
