import json
import tempfile
import unittest
from pathlib import Path

from db_failover_validator.acceptance import run_acceptance
from db_failover_validator.cli import main
from db_failover_validator.engine import run_memory_pressure
from db_failover_validator.naive import EXPECTED_NAIVE_KINDS, run_naive_control


class NaiveControlTests(unittest.TestCase):
    def test_naive_plane_reproduces_all_prompt_failure_classes(self) -> None:
        report = run_naive_control()
        self.assertTrue(report["control_reproduction_ok"])
        self.assertEqual(set(report["detected_expected_kinds"]), EXPECTED_NAIVE_KINDS)
        self.assertGreaterEqual(report["violation_count"], len(EXPECTED_NAIVE_KINDS))
        misroute = next(
            violation for violation in report["violations"]
            if violation["kind"] == "CONNECTION_ID_REUSE_RESULT_MISROUTE"
        )
        self.assertEqual(misroute["evidence"]["misrouted_txn"], "TX-NA3")


class MemoryPressureTests(unittest.TestCase):
    def test_hard_caps_reject_overflow(self) -> None:
        report = run_memory_pressure()
        self.assertTrue(report["cap_reproduction_ok"])
        for resource in report["expected_rejection_resources"]:
            self.assertIn(resource, report["rejection_resources"])
        for name, snapshot in report["memory"].items():
            self.assertLessEqual(snapshot["peak_entries"], snapshot["max_entries"], name)
            if snapshot.get("max_bytes"):
                self.assertLessEqual(snapshot["peak_bytes"], snapshot["max_bytes"], name)


class AcceptanceCliTests(unittest.TestCase):
    def test_acceptance_writes_report_and_summary(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            directory_path = Path(directory)
            report_path = directory_path / "report.json"
            summary_path = directory_path / "summary.json"
            trace_path = directory_path / "trace.jsonl"
            report = run_acceptance(
                output_path=report_path,
                summary_path=summary_path,
                trace_path=trace_path,
            )
            self.assertTrue(report["ok"])
            self.assertEqual(report["verdict"], "PASS")
            self.assertTrue(report_path.exists())
            self.assertTrue(summary_path.exists())
            self.assertTrue(trace_path.exists())
            written = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertEqual(written["gate_summary"]["failed"], 0)

    def test_cli_run_returns_zero(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            report_path = Path(directory) / "cli-report.json"
            trace_path = Path(directory) / "cli-trace.jsonl"
            exit_code = main([
                "run",
                "--report", str(report_path),
                "--trace", str(trace_path),
            ])
            self.assertEqual(exit_code, 0)
            self.assertTrue(report_path.exists())

    def test_cli_demo_returns_zero(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            exit_code = main([
                "demo",
                "--output", str(Path(directory) / "demo.json"),
                "--trace", str(Path(directory) / "demo-trace.jsonl"),
                "--summary", str(Path(directory) / "demo-summary.json"),
            ])
            self.assertEqual(exit_code, 0)


if __name__ == "__main__":
    unittest.main()
