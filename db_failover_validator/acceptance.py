"""Acceptance gates and JSON report aggregation."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Optional

from .engine import CanonicalResult, run_canonical, run_memory_pressure
from .naive import run_naive_control
from .scenario import project_paths


def gate(
    gate_id: str,
    passed: bool,
    detail: str,
    actual: Any = None,
    threshold: Any = None,
) -> dict[str, Any]:
    return {
        "id": gate_id,
        "pass": bool(passed),
        "detail": detail,
        "actual": actual,
        "threshold": threshold,
    }


def _memory_gates(memory: dict[str, dict[str, Any]], prefix: str = "memory") -> list[dict[str, Any]]:
    gates: list[dict[str, Any]] = []
    for name, snapshot in memory.items():
        max_entries = snapshot.get("max_entries")
        max_bytes = snapshot.get("max_bytes")
        peak_entries = snapshot.get("peak_entries", snapshot.get("peak_depth", 0))
        peak_bytes = snapshot.get("peak_bytes") or 0
        breached_entries = max_entries is not None and peak_entries > max_entries
        breached_bytes = bool(max_bytes) and peak_bytes > max_bytes
        passed = not breached_entries and not breached_bytes
        gates.append(
            gate(
                f"{prefix}-{name}",
                passed,
                f"{name}: peak {peak_entries} entries / {peak_bytes} bytes "
                f"(caps {max_entries}/{max_bytes or 'unbounded-bytes'})",
                {
                    "peak_entries": peak_entries,
                    "peak_bytes": peak_bytes,
                    "rejections": snapshot.get("rejections", 0),
                },
                "peak <= configured hard cap",
            )
        )
    return gates


def evaluate_canonical(result: CanonicalResult) -> tuple[list[dict[str, Any]], list[Any]]:
    system = result.system
    scenario = result.scenario
    performance = result.performance
    slo = scenario.get("slo", {})
    deadline = int(slo.get("recovery_deadline_ms", 5_000))
    min_ratio = float(slo.get("min_throughput_ratio", 0.80))
    max_p99_ratio = float(slo.get("max_p99_ratio", 1.15))

    violations = system.audit()
    gates: list[dict[str, Any]] = []
    gates.append(
        gate(
            "safe-invariants",
            not violations,
            f"{len(violations)} independent invariant violation(s)",
            len(violations),
            "0",
        )
    )
    gates.append(
        gate(
            "recovery-deadline",
            result.recovery_time_ms <= deadline,
            f"critical recovery {result.recovery_time_ms} ms vs deadline {deadline} ms",
            result.recovery_time_ms,
            f"<= {deadline} ms",
        )
    )
    throughput_ratio = float(performance["throughput_ratio"])
    p99_ratio = float(performance["p99_ratio"])
    gates.append(
        gate(
            "normal-throughput-ratio",
            throughput_ratio >= min_ratio,
            f"paired deterministic workload throughput ratio {throughput_ratio:.4f}",
            throughput_ratio,
            f">= {min_ratio:.2f}",
        )
    )
    gates.append(
        gate(
            "normal-p99-growth",
            p99_ratio <= max_p99_ratio + 1e-9,
            f"paired deterministic workload P99 ratio {p99_ratio:.4f}",
            p99_ratio,
            f"<= {max_p99_ratio:.2f}",
        )
    )
    unaffected = performance["unaffected"]
    unaffected_ok = (
        unaffected["failures"] == 0
        and float(unaffected["p99_ratio"]) <= max_p99_ratio + 1e-9
    )
    gates.append(
        gate(
            "unaffected-pool-service",
            unaffected_ok,
            f"pool-b {unaffected['safe']['requests']} requests, {unaffected['failures']} failures, "
            f"P99 ratio {unaffected['p99_ratio']:.4f}",
            {
                "requests": unaffected["safe"]["requests"],
                "failures": unaffected["failures"],
                "p99_ratio": unaffected["p99_ratio"],
                "throughput_ratio": unaffected["throughput_ratio"],
            },
            f"0 failures and P99 ratio <= {max_p99_ratio:.2f}",
        )
    )

    exact_once_problems: list[str] = []
    for txn in system.transactions.values():
        if txn.outcome_applications != 1:
            exact_once_problems.append(f"{txn.txn_id}:{txn.outcome_applications}")
    for outcome in system.outcomes.values():
        if outcome.delivered_count != 1:
            exact_once_problems.append(f"{outcome.result_id}:delivered={outcome.delivered_count}")
    gates.append(
        gate(
            "commit-rollback-exactly-once",
            not exact_once_problems,
            "every terminal transaction has exactly one applied outcome and every envelope is delivered once",
            exact_once_problems,
            "one outcome application per transaction",
        )
    )

    blocked_codes = {record["code"] for record in system.blocked}
    expected_codes = set(scenario.get("expected_blocked_codes", []))
    missing_codes = sorted(expected_codes - blocked_codes)
    gates.append(
        gate(
            "attack-attempts-blocked",
            not missing_codes,
            f"blocked codes observed: {sorted(blocked_codes)}",
            {"observed": sorted(blocked_codes), "missing": missing_codes},
            sorted(expected_codes),
        )
    )

    tx_a1 = system.get_transaction("TX-A1")
    tx_a3 = system.get_transaction("TX-A3")
    current_slot1 = system.pool("pool-a").get_by_slot(1)
    slot_reuse_ok = (
        tx_a1.slot_id == tx_a3.slot_id == 1
        and tx_a1.connection_token != tx_a3.connection_token
        and current_slot1 is not None
        and current_slot1.token == tx_a3.connection_token
        and current_slot1.active_txn_id is None
    )
    gates.append(
        gate(
            "connection-generation-identity",
            slot_reuse_ok,
            "numeric slot 1 was reused only by a new unique incarnation; late old token is not current",
            {
                "old_token": tx_a1.connection_token,
                "new_token": tx_a3.connection_token,
                "current_slot_token": current_slot1.token if current_slot1 else None,
            },
            "same slot_id, different lease token",
        )
    )

    read_routing_ok = all(
        observation.get("actual_node_id") == observation.get("route_node_id")
        and system.topology.authorize_read(observation["actual_node_id"])
        for observation in system.read_observations
    )
    gates.append(
        gate(
            "read-only-instance-routing",
            read_routing_ok,
            f"{len(system.read_observations)} read observations all matched an authorized serving node",
            len(system.read_observations),
            "0 reads on fenced/wrong instance",
        )
    )

    memory = system.memory_snapshot()
    gates.extend(_memory_gates(memory, prefix="canonical-memory"))
    canonical_rejections = sum(
        snapshot.get("rejections", 0) for snapshot in memory.values()
    )
    gates.append(
        gate(
            "canonical-no-capacity-rejections",
            canonical_rejections == 0,
            f"canonical workload produced {canonical_rejections} capacity rejection(s)",
            canonical_rejections,
            "0",
        )
    )
    return gates, violations


def evaluate_memory_pressure(memory_run: dict[str, Any]) -> list[dict[str, Any]]:
    gates = [
        gate(
            "memory-pressure-hard-caps",
            bool(memory_run.get("cap_reproduction_ok")),
            "flood reached every required hard cap and received bounded rejection/backpressure",
            {
                "rejection_resources": memory_run.get("rejection_resources", []),
                "expected": memory_run.get("expected_rejection_resources", []),
            },
            "all expected resources reject overflow",
        )
    ]
    gates.extend(_memory_gates(memory_run["memory"], prefix="pressure-memory"))
    return gates


def _canonical_summary(result: CanonicalResult, gates: list[dict[str, Any]], violations: list[Any]) -> dict[str, Any]:
    system = result.system
    return {
        "name": result.scenario.get("name"),
        "recovery_time_ms": result.recovery_time_ms,
        "recovery_deadline_ms": result.scenario.get("slo", {}).get("recovery_deadline_ms", 5000),
        "performance": result.performance,
        "violation_count": len(violations),
        "violations": [violation.as_dict() for violation in violations],
        "slo_checks": gates,
        "blocked": list(system.blocked),
        "recoveries": [record.as_dict() for record in system.recoveries],
        "read_observations": list(system.read_observations),
        "transactions": {txn_id: txn.as_dict() for txn_id, txn in system.transactions.items()},
        "memory": system.memory_snapshot(),
        "stats": dict(system.stats),
        "topology": system.topology.snapshot(),
        "database": system.database.snapshot(),
        "trace_event_count": len(system.trace.events),
    }


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=False)
        handle.write("\n")


def run_acceptance(
    output_path: Optional[str | Path] = None,
    summary_path: Optional[str | Path] = None,
    trace_path: Optional[str | Path] = None,
) -> dict[str, Any]:
    paths = project_paths()
    report_path = Path(output_path or paths["artifacts"] / "database-failover-report.json")
    summary_file = Path(summary_path or paths["artifacts"] / "acceptance-summary.json")
    trace_file = Path(trace_path or paths["artifacts"] / "trace.jsonl")
    trace_file.parent.mkdir(parents=True, exist_ok=True)
    if trace_file.exists():
        trace_file.unlink()

    canonical = run_canonical(trace_path=str(trace_file))
    canonical_gates, violations = evaluate_canonical(canonical)
    naive_control = run_naive_control()
    memory_pressure = run_memory_pressure()
    pressure_gates = evaluate_memory_pressure(memory_pressure)
    all_gates = canonical_gates + pressure_gates

    gates_passed = all(gate_item["pass"] for gate_item in all_gates)
    verdict = "PASS" if gates_passed and naive_control["control_reproduction_ok"] and not violations else "FAIL"
    report = {
        "name": "database-connection-pool-failover-validator",
        "verdict": verdict,
        "ok": verdict == "PASS",
        "canonical": _canonical_summary(canonical, canonical_gates, violations),
        "slo_checks": all_gates,
        "naive_control": naive_control,
        "memory_pressure": {
            key: value for key, value in memory_pressure.items() if key != "memory"
        },
        "memory_pressure_memory": memory_pressure["memory"],
        "gate_summary": {
            "total": len(all_gates),
            "passed": sum(1 for item in all_gates if item["pass"]),
            "failed": sum(1 for item in all_gates if not item["pass"]),
        },
    }
    write_json(report_path, report)
    summary = {
        "verdict": verdict,
        "ok": report["ok"],
        "report_path": str(report_path),
        "trace_path": str(trace_file),
        "gate_summary": report["gate_summary"],
        "recovery_time_ms": canonical.recovery_time_ms,
        "throughput_ratio": canonical.performance["throughput_ratio"],
        "p99_ratio": canonical.performance["p99_ratio"],
        "unaffected_p99_ratio": canonical.performance["unaffected"]["p99_ratio"],
        "safe_violation_count": len(violations),
        "naive_violation_count": naive_control["violation_count"],
        "naive_expected_detected": naive_control["detected_expected_kinds"],
        "memory_cap_reproduction_ok": memory_pressure["cap_reproduction_ok"],
        "failed_gates": [item["id"] for item in all_gates if not item["pass"]],
    }
    write_json(summary_file, summary)
    return report
