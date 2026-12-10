"""Command-line entry points for the failover validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Optional, Sequence

from .acceptance import evaluate_canonical, run_acceptance, write_json
from .engine import run_canonical
from .scenario import project_paths


def _print_acceptance_summary(report: dict) -> None:
    summary = report["gate_summary"]
    print(f"verdict={report['verdict']} gates={summary['passed']}/{summary['total']}")
    canonical = report["canonical"]
    perf = canonical["performance"]
    print(
        f"recovery_ms={canonical['recovery_time_ms']} "
        f"throughput_ratio={perf['throughput_ratio']:.4f} "
        f"p99_ratio={perf['p99_ratio']:.4f} "
        f"unaffected_p99_ratio={perf['unaffected']['p99_ratio']:.4f}"
    )
    print(
        f"safe_violations={canonical['violation_count']} "
        f"naive_violations={report['naive_control']['violation_count']} "
        f"naive_expected={len(report['naive_control']['detected_expected_kinds'])}/"
        f"{len(report['naive_control']['expected_kinds'])}"
    )
    failed = [gate_item["id"] for gate_item in report["slo_checks"] if not gate_item["pass"]]
    if failed:
        print("failed_gates=" + ",".join(failed), file=sys.stderr)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="db-failover-validator",
        description="Deterministic database connection pool failover invariant and SLO validator.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    acceptance = subparsers.add_parser("acceptance", help="run canonical, naive control and memory pressure")
    acceptance.add_argument("--output", default=None, help="full JSON report path")
    acceptance.add_argument("--summary", default=None, help="CI summary JSON path")
    acceptance.add_argument("--trace", default=None, help="JSONL trace path")

    run = subparsers.add_parser("run", help="replay only the canonical safe scenario")
    run.add_argument("--scenario", default=None, help="canonical scenario JSON path")
    run.add_argument("--report", default=None, help="canonical report JSON path")
    run.add_argument("--trace", default=None, help="JSONL trace path")

    demo = subparsers.add_parser("demo", help="run full acceptance and print a concise summary")
    demo.add_argument("--output", default=None)
    demo.add_argument("--summary", default=None)
    demo.add_argument("--trace", default=None)
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    paths = project_paths()

    if args.command == "acceptance":
        report = run_acceptance(
            output_path=args.output,
            summary_path=args.summary,
            trace_path=args.trace,
        )
        _print_acceptance_summary(report)
        print(f"report={paths['artifacts'] / 'database-failover-report.json' if args.output is None else args.output}")
        return 0 if report["ok"] else 1

    if args.command == "run":
        trace_path = args.trace or str(paths["artifacts"] / "canonical-trace.jsonl")
        Path(trace_path).unlink(missing_ok=True)
        result = run_canonical(trace_path=trace_path, scenario_path=args.scenario)
        gates, violations = evaluate_canonical(result)
        report = {
            "name": result.scenario.get("name"),
            "verdict": "PASS" if all(item["pass"] for item in gates) and not violations else "FAIL",
            "recovery_time_ms": result.recovery_time_ms,
            "performance": result.performance,
            "slo_checks": gates,
            "violations": [violation.as_dict() for violation in violations],
            "blocked": result.system.blocked,
            "recoveries": [record.as_dict() for record in result.system.recoveries],
            "memory": result.system.memory_snapshot(),
        }
        output = Path(args.report or paths["artifacts"] / "canonical-report.json")
        write_json(output, report)
        print(f"verdict={report['verdict']} report={output} trace={trace_path}")
        for item in gates:
            if not item["pass"]:
                print(f"FAILED {item['id']}: {item['detail']}", file=sys.stderr)
        return 0 if report["verdict"] == "PASS" else 1

    if args.command == "demo":
        report = run_acceptance(
            output_path=args.output or paths["artifacts"] / "demo-report.json",
            summary_path=args.summary or paths["artifacts"] / "demo-summary.json",
            trace_path=args.trace or paths["artifacts"] / "demo-trace.jsonl",
        )
        _print_acceptance_summary(report)
        return 0 if report["ok"] else 1

    parser.error(f"unknown command {args.command}")
    return 2
