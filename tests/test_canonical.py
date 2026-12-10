import tempfile
import unittest
from pathlib import Path

from db_failover_validator.acceptance import evaluate_canonical
from db_failover_validator.engine import run_canonical


class CanonicalScenarioTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tempdir = tempfile.TemporaryDirectory()
        cls.trace_path = str(Path(cls.tempdir.name) / "trace.jsonl")
        cls.result = run_canonical(trace_path=cls.trace_path)
        cls.gates, cls.violations = evaluate_canonical(cls.result)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.tempdir.cleanup()

    def test_safe_invariants_and_gates_pass(self) -> None:
        self.assertEqual(self.violations, [])
        failed = [gate["id"] for gate in self.gates if not gate["pass"]]
        self.assertEqual(failed, [], msg=str([g for g in self.gates if not g["pass"]]))

    def test_recovery_meets_five_second_deadline(self) -> None:
        self.assertEqual(self.result.recovery_time_ms, 250)
        self.assertLessEqual(self.result.recovery_time_ms, 5000)

    def test_slo_ratios_meet_requirements(self) -> None:
        performance = self.result.performance
        self.assertGreaterEqual(performance["throughput_ratio"], 0.80)
        self.assertLessEqual(performance["p99_ratio"], 1.15)
        self.assertEqual(performance["unaffected"]["failures"], 0)
        self.assertLessEqual(performance["unaffected"]["p99_ratio"], 1.15)

    def test_expected_attack_classes_are_blocked(self) -> None:
        codes = {record["code"] for record in self.result.system.blocked}
        expected = set(self.result.scenario["expected_blocked_codes"])
        self.assertTrue(expected.issubset(codes), msg=f"missing {expected - codes}")

    def test_slot_reuse_has_distinct_generation_and_late_result_rejected(self) -> None:
        system = self.result.system
        old = system.get_transaction("TX-A1")
        new = system.get_transaction("TX-A3")
        self.assertEqual(old.slot_id, new.slot_id, 1)
        self.assertNotEqual(old.connection_token, new.connection_token)
        current = system.pool("pool-a").get_by_slot(1)
        self.assertEqual(current.token, new.connection_token)
        late_blocks = [
            record for record in system.blocked
            if record["code"] == "LATE_RESULT_STALE_INCARNATION"
        ]
        self.assertEqual(len(late_blocks), 1)
        self.assertEqual(system.misrouted_results, [])

    def test_all_transactions_have_exactly_one_outcome(self) -> None:
        for txn in self.result.system.transactions.values():
            self.assertEqual(
                txn.outcome_applications,
                1,
                msg=f"{txn.txn_id}: {txn.state.value} applications={txn.outcome_applications}",
            )
        for outcome in self.result.system.outcomes.values():
            self.assertEqual(outcome.delivered_count, 1, msg=outcome.result_id)

    def test_memory_peaks_respect_caps(self) -> None:
        for name, snapshot in self.result.system.memory_snapshot().items():
            self.assertLessEqual(snapshot["peak_entries"], snapshot["max_entries"], msg=name)
            if snapshot.get("max_bytes"):
                self.assertLessEqual(snapshot["peak_bytes"], snapshot["max_bytes"], msg=name)

    def test_trace_file_was_written(self) -> None:
        self.assertTrue(Path(self.trace_path).exists())
        self.assertGreater(Path(self.trace_path).stat().st_size, 0)


if __name__ == "__main__":
    unittest.main()
