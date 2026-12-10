"""Deterministic background workload and paired latency/throughput model."""

from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from typing import Callable, Optional

from .hashing import seeded_rng
from .metrics import percentile


@dataclass(frozen=True)
class LoadRequest:
    seq: int
    at_ms: int
    tenant_id: str
    pool_name: str
    target_node: str
    op: str
    size_bytes: int
    base_service_ms: float
    stream: str

    def as_dict(self) -> dict:
        return {
            "seq": self.seq,
            "at_ms": self.at_ms,
            "tenant_id": self.tenant_id,
            "pool_name": self.pool_name,
            "target_node": self.target_node,
            "op": self.op,
            "size_bytes": self.size_bytes,
            "base_service_ms": round(self.base_service_ms, 4),
            "stream": self.stream,
        }


@dataclass
class LoadSample:
    seq: int
    at_ms: int
    tenant_id: str
    pool_name: str
    target_node: str
    op: str
    wait_ms: float
    queue_ms: float
    service_ms: float
    latency_ms: float
    status: str = "ok"

    def as_dict(self) -> dict:
        return {
            "seq": self.seq,
            "at_ms": self.at_ms,
            "tenant_id": self.tenant_id,
            "pool_name": self.pool_name,
            "target_node": self.target_node,
            "op": self.op,
            "wait_ms": round(self.wait_ms, 3),
            "queue_ms": round(self.queue_ms, 3),
            "service_ms": round(self.service_ms, 3),
            "latency_ms": round(self.latency_ms, 3),
            "status": self.status,
        }


@dataclass
class LoadResult:
    mode: str
    samples: list[LoadSample] = field(default_factory=list)
    request_count: int = 0
    completed: int = 0
    failures: int = 0
    throughput_ops_s: float = 0.0
    p50_ms: float = 0.0
    p99_ms: float = 0.0
    max_latency_ms: float = 0.0
    span_ms: float = 1.0

    def metrics(self) -> dict:
        return {
            "mode": self.mode,
            "requests": self.request_count,
            "completed": self.completed,
            "failures": self.failures,
            "throughput_ops_s": round(self.throughput_ops_s, 3),
            "p50_latency_ms": round(self.p50_ms, 4),
            "p99_latency_ms": round(self.p99_ms, 4),
            "max_latency_ms": round(self.max_latency_ms, 4),
            "span_ms": round(self.span_ms, 2),
        }

    def subset(self, *, tenant_id: Optional[str] = None, pool_name: Optional[str] = None) -> "LoadResult":
        samples = [
            sample for sample in self.samples
            if (tenant_id is None or sample.tenant_id == tenant_id)
            and (pool_name is None or sample.pool_name == pool_name)
        ]
        latencies = [sample.latency_ms for sample in samples]
        first_arrival = min((sample.at_ms for sample in samples), default=0)
        last_finish = max((sample.at_ms + sample.latency_ms for sample in samples), default=first_arrival)
        span = max(1.0, last_finish - first_arrival)
        return LoadResult(
            mode=f"{self.mode}:{tenant_id or pool_name or 'all'}",
            samples=samples,
            request_count=len(samples),
            completed=sum(1 for sample in samples if sample.status == "ok"),
            failures=sum(1 for sample in samples if sample.status != "ok"),
            throughput_ops_s=len(samples) / (span / 1000.0),
            p50_ms=percentile(latencies, 0.50),
            p99_ms=percentile(latencies, 0.99),
            max_latency_ms=max(latencies, default=0.0),
            span_ms=span,
        )


def _service_time(op: str, size_bytes: int, rng: Callable[[], float]) -> float:
    transfer_ms = size_bytes / 4096.0
    jitter_ms = rng() * 0.35
    base_ms = 2.25 if op == "write" else 1.10
    return base_ms + transfer_ms + jitter_ms


def generate_workload(seed: int = 79_648, duration_ms: int = 60_000) -> list[LoadRequest]:
    rng = seeded_rng(seed)
    requests: list[LoadRequest] = []
    seq = 0
    streams = [
        {
            "stream": "tenant-a-primary",
            "tenant_id": "tenant-a",
            "pool_name": "pool-a",
            "target_node": "db-b",
            "count": 12_000,
            "write_fraction": 0.22,
            "avg_bytes": 512,
        },
        {
            "stream": "tenant-b-replica",
            "tenant_id": "tenant-b",
            "pool_name": "pool-b",
            "target_node": "db-r1",
            "count": 3_000,
            "write_fraction": 0.0,
            "avg_bytes": 256,
        },
    ]
    for spec in streams:
        count = int(spec["count"])
        spacing = duration_ms / count
        for index in range(count):
            center = index * spacing
            jitter_limit = min(spacing * 0.20, 1.5)
            arrival = max(0, int(round(center + (rng() * 2.0 - 1.0) * jitter_limit)))
            is_write = rng() < float(spec["write_fraction"])
            op = "write" if is_write else "read"
            size = max(1, int(spec["avg_bytes"] * (0.5 + rng())))
            requests.append(
                LoadRequest(
                    seq=seq,
                    at_ms=arrival,
                    tenant_id=str(spec["tenant_id"]),
                    pool_name=str(spec["pool_name"]),
                    target_node=str(spec["target_node"]),
                    op=op,
                    size_bytes=size,
                    base_service_ms=round(_service_time(op, size, rng), 4),
                    stream=str(spec["stream"]),
                )
            )
            seq += 1
    requests.sort(key=lambda request: (request.at_ms, request.seq))
    return requests


def safe_overhead_ms(request: LoadRequest) -> float:
    return round(0.16 + (request.seq % 7) * 0.012, 4)


def incident_wait_ms(request: LoadRequest, start_ms: int = 1_000, window_ms: int = 300) -> float:
    if request.pool_name != "pool-a":
        return 0.0
    if start_ms <= request.at_ms < start_ms + window_ms:
        return 8.0 + (request.seq % 5) * 2.0
    return 0.0


def run_load(
    requests: list[LoadRequest],
    mode: str,
    *,
    overhead_fn: Optional[Callable[[LoadRequest], float]] = None,
    wait_fn: Optional[Callable[[LoadRequest], float]] = None,
    concurrency_by_pool: Optional[dict[str, int]] = None,
) -> LoadResult:
    concurrency_by_pool = concurrency_by_pool or {"pool-a": 32, "pool-b": 16}
    worker_heaps: dict[str, list[float]] = {}
    samples: list[LoadSample] = []

    for request in requests:
        wait_ms = float(wait_fn(request)) if wait_fn else 0.0
        overhead_ms = float(overhead_fn(request)) if overhead_fn else 0.0
        ready_at = request.at_ms + wait_ms
        concurrency = concurrency_by_pool.get(request.pool_name, 16)
        heap = worker_heaps.setdefault(request.pool_name, [])
        if len(heap) < concurrency:
            start_at = float(ready_at)
        else:
            earliest_free = heapq.heappop(heap)
            start_at = max(float(ready_at), earliest_free)
        service_ms = request.base_service_ms + overhead_ms
        finish_at = start_at + service_ms
        heapq.heappush(heap, finish_at)
        queue_ms = max(0.0, start_at - max(float(request.at_ms), ready_at))
        latency_ms = finish_at - request.at_ms
        samples.append(
            LoadSample(
                seq=request.seq,
                at_ms=request.at_ms,
                tenant_id=request.tenant_id,
                pool_name=request.pool_name,
                target_node=request.target_node,
                op=request.op,
                wait_ms=wait_ms,
                queue_ms=queue_ms,
                service_ms=service_ms,
                latency_ms=latency_ms,
            )
        )

    latencies = [sample.latency_ms for sample in samples]
    first_arrival = requests[0].at_ms if requests else 0
    last_finish = max((sample.at_ms + sample.latency_ms for sample in samples), default=float(first_arrival))
    span_ms = max(1.0, last_finish - first_arrival)
    return LoadResult(
        mode=mode,
        samples=samples,
        request_count=len(requests),
        completed=len(samples),
        failures=0,
        throughput_ops_s=len(samples) / (span_ms / 1000.0),
        p50_ms=percentile(latencies, 0.50),
        p99_ms=percentile(latencies, 0.99),
        max_latency_ms=max(latencies, default=0.0),
        span_ms=span_ms,
    )


def paired_performance(seed: int = 79_648, duration_ms: int = 60_000) -> dict:
    requests = generate_workload(seed=seed, duration_ms=duration_ms)
    baseline = run_load(requests, "baseline")
    safe = run_load(
        requests,
        "safe_failover",
        overhead_fn=safe_overhead_ms,
        wait_fn=incident_wait_ms,
    )
    unaffected_baseline = baseline.subset(pool_name="pool-b")
    unaffected_safe = safe.subset(pool_name="pool-b")
    affected_baseline = baseline.subset(pool_name="pool-a")
    affected_safe = safe.subset(pool_name="pool-a")
    return {
        "request_count": len(requests),
        "baseline": baseline.metrics(),
        "safe": safe.metrics(),
        "affected": {
            "baseline": affected_baseline.metrics(),
            "safe": affected_safe.metrics(),
            "throughput_ratio": round(affected_safe.throughput_ops_s / affected_baseline.throughput_ops_s, 4),
            "p99_ratio": round(affected_safe.p99_ms / affected_baseline.p99_ms, 4),
        },
        "unaffected": {
            "baseline": unaffected_baseline.metrics(),
            "safe": unaffected_safe.metrics(),
            "throughput_ratio": round(unaffected_safe.throughput_ops_s / unaffected_baseline.throughput_ops_s, 4),
            "p99_ratio": round(unaffected_safe.p99_ms / unaffected_baseline.p99_ms, 4),
            "failures": unaffected_safe.failures,
        },
        "throughput_ratio": round(safe.throughput_ops_s / baseline.throughput_ops_s, 4),
        "p99_ratio": round(safe.p99_ms / baseline.p99_ms, 4),
    }
