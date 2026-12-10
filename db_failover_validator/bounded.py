"""Hard-bounded registries, queues and a capped trace recorder."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any, Generic, Iterable, Optional, TypeVar

from .errors import CapacityExceeded

T = TypeVar("T")


def estimate_bytes(value: Any, default: int = 128) -> int:
    weight = getattr(value, "memory_bytes", None)
    if callable(weight):
        try:
            return max(1, int(weight()))
        except Exception:
            pass
    if isinstance(value, str):
        return max(1, len(value.encode("utf-8")))
    try:
        return max(default, len(repr(value).encode("utf-8")))
    except Exception:
        return default


@dataclass
class BoundedRegistry(Generic[T]):
    """A keyed table with simultaneous entry and byte caps.

    Every state table in the validator allocates through this class.  Peak
    usage and rejection reasons are retained for acceptance reports.
    """

    name: str
    max_entries: int
    max_bytes: int = 0
    default_weight: int = 128
    _items: dict[str, T] = field(default_factory=dict, repr=False)
    _weights: dict[str, int] = field(default_factory=dict, repr=False)
    _bytes: int = 0
    peak_entries: int = 0
    peak_bytes: int = 0
    admissions: int = 0
    rejections: int = 0
    rejection_reasons: dict[str, int] = field(default_factory=dict)

    def _reject(self, reason: str, key: str) -> None:
        self.rejections += 1
        self.rejection_reasons[reason] = self.rejection_reasons.get(reason, 0) + 1

    def add(self, key: str, value: T, weight: Optional[int] = None) -> T:
        item_bytes = estimate_bytes(value, self.default_weight) if weight is None else max(1, int(weight))
        if key in self._items:
            self._bytes -= self._weights[key]
            self._items[key] = value
            self._weights[key] = item_bytes
            self._bytes += item_bytes
            return value

        if len(self._items) >= self.max_entries:
            self._reject("entries", key)
            raise CapacityExceeded(self.name, "entries", self.max_entries, len(self._items))
        if self.max_bytes and self._bytes + item_bytes > self.max_bytes:
            self._reject("bytes", key)
            raise CapacityExceeded(self.name, "bytes", self.max_bytes, self._bytes + item_bytes)

        self._items[key] = value
        self._weights[key] = item_bytes
        self._bytes += item_bytes
        self.admissions += 1
        self.peak_entries = max(self.peak_entries, len(self._items))
        self.peak_bytes = max(self.peak_bytes, self._bytes)
        return value

    def put(self, key: str, value: T, weight: Optional[int] = None) -> T:
        return self.add(key, value, weight)

    def get(self, key: str, default: Optional[T] = None) -> Optional[T]:
        return self._items.get(key, default)

    def require(self, key: str) -> T:
        try:
            return self._items[key]
        except KeyError as exc:
            raise KeyError(f"{self.name}: unknown key {key!r}") from exc

    def remove(self, key: str) -> Optional[T]:
        if key not in self._items:
            return None
        value = self._items.pop(key)
        self._bytes -= self._weights.pop(key)
        return value

    def discard(self, key: str) -> None:
        self.remove(key)

    def contains(self, key: str) -> bool:
        return key in self._items

    def keys(self) -> Iterable[str]:
        return list(self._items.keys())

    def values(self) -> list[T]:
        return list(self._items.values())

    def items(self) -> list[tuple[str, T]]:
        return list(self._items.items())

    def clear(self) -> None:
        self._items.clear()
        self._weights.clear()
        self._bytes = 0

    def __contains__(self, key: object) -> bool:
        return key in self._items

    def __len__(self) -> int:
        return len(self._items)

    @property
    def bytes_used(self) -> int:
        return self._bytes

    def snapshot(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "max_entries": self.max_entries,
            "max_bytes": self.max_bytes or None,
            "entries": len(self._items),
            "bytes": self._bytes,
            "peak_entries": self.peak_entries,
            "peak_bytes": self.peak_bytes,
            "admissions": self.admissions,
            "rejections": self.rejections,
            "rejection_reasons": dict(self.rejection_reasons),
        }


@dataclass
class BoundedQueue(Generic[T]):
    """FIFO queue with depth and estimated-byte caps."""

    name: str
    max_entries: int
    max_bytes: int = 0
    default_weight: int = 128
    _queue: deque[tuple[str, T, int]] = field(default_factory=deque, repr=False)
    _bytes: int = 0
    peak_depth: int = 0
    peak_bytes: int = 0
    enqueued: int = 0
    dequeued: int = 0
    rejections: int = 0
    rejection_reasons: dict[str, int] = field(default_factory=dict)
    _next_id: int = 0

    def _reject(self, reason: str) -> None:
        self.rejections += 1
        self.rejection_reasons[reason] = self.rejection_reasons.get(reason, 0) + 1

    def put(self, item: T, weight: Optional[int] = None, key: Optional[str] = None) -> str:
        item_bytes = estimate_bytes(item, self.default_weight) if weight is None else max(1, int(weight))
        if len(self._queue) >= self.max_entries:
            self._reject("entries")
            raise CapacityExceeded(self.name, "queue entries", self.max_entries, len(self._queue))
        if self.max_bytes and self._bytes + item_bytes > self.max_bytes:
            self._reject("bytes")
            raise CapacityExceeded(self.name, "queue bytes", self.max_bytes, self._bytes + item_bytes)
        self._next_id += 1
        item_key = key or f"{self.name}-item-{self._next_id}"
        self._queue.append((item_key, item, item_bytes))
        self._bytes += item_bytes
        self.enqueued += 1
        self.peak_depth = max(self.peak_depth, len(self._queue))
        self.peak_bytes = max(self.peak_bytes, self._bytes)
        return item_key

    def get(self) -> T:
        if not self._queue:
            raise IndexError(f"{self.name} is empty")
        _, item, item_bytes = self._queue.popleft()
        self._bytes -= item_bytes
        self.dequeued += 1
        return item

    def peek(self) -> T:
        if not self._queue:
            raise IndexError(f"{self.name} is empty")
        return self._queue[0][1]

    def remove_item(self, predicate) -> Optional[T]:
        for index, (_, item, item_bytes) in enumerate(self._queue):
            if predicate(item):
                del self._queue[index]
                self._bytes -= item_bytes
                return item
        return None

    def __len__(self) -> int:
        return len(self._queue)

    @property
    def bytes_used(self) -> int:
        return self._bytes

    def snapshot(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "max_entries": self.max_entries,
            "max_bytes": self.max_bytes or None,
            "depth": len(self._queue),
            "bytes": self._bytes,
            "peak_depth": self.peak_depth,
            "peak_entries": self.peak_depth,
            "peak_bytes": self.peak_bytes,
            "enqueued": self.enqueued,
            "dequeued": self.dequeued,
            "rejections": self.rejections,
            "rejection_reasons": dict(self.rejection_reasons),
        }


class TraceRecorder:
    """Capped in-memory event ring plus optional JSONL append sink."""

    def __init__(self, path: Optional[str] = None, max_events: int = 4096):
        self.path = path
        self.events: deque[dict[str, Any]] = deque(maxlen=max_events)
        self.recorded = 0

    def record(self, code: str, at: int, **evidence: Any) -> dict[str, Any]:
        event = {"t": int(at), "code": code, **evidence}
        self.events.append(event)
        self.recorded += 1
        if self.path:
            import json
            from pathlib import Path

            path = Path(self.path)
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")
        return event

    def as_list(self) -> list[dict[str, Any]]:
        return list(self.events)
