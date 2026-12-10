import unittest

from db_failover_validator.bounded import BoundedQueue, BoundedRegistry, TraceRecorder
from db_failover_validator.errors import CapacityExceeded
from db_failover_validator.metrics import percentile


class BoundedRegistryTests(unittest.TestCase):
    def test_entry_cap_is_hard(self) -> None:
        table = BoundedRegistry("test", max_entries=2, max_bytes=0)
        table.add("a", object(), weight=10)
        table.add("b", object(), weight=10)
        with self.assertRaises(CapacityExceeded):
            table.add("c", object(), weight=10)
        self.assertEqual(len(table), 2)
        self.assertEqual(table.peak_entries, 2)
        self.assertEqual(table.rejections, 1)
        self.assertEqual(table.rejection_reasons["entries"], 1)

    def test_byte_cap_is_hard(self) -> None:
        table = BoundedRegistry("bytes", max_entries=10, max_bytes=25)
        table.add("a", "x" * 10, weight=10)
        table.add("b", "y" * 10, weight=10)
        with self.assertRaises(CapacityExceeded):
            table.add("c", "z" * 10, weight=10)
        self.assertEqual(table.bytes_used, 20)
        self.assertEqual(table.peak_bytes, 20)

    def test_remove_and_replace_accounts_bytes(self) -> None:
        table = BoundedRegistry("replace", max_entries=3, max_bytes=100)
        table.add("a", "a", weight=10)
        table.add("a", "longer-value", weight=20)
        self.assertEqual(table.bytes_used, 20)
        removed = table.remove("a")
        self.assertIsNotNone(removed)
        self.assertEqual(table.bytes_used, 0)
        self.assertNotIn("a", table)


class BoundedQueueTests(unittest.TestCase):
    def test_fifo_and_caps(self) -> None:
        queue = BoundedQueue("wait", max_entries=2, max_bytes=100)
        queue.put("one", weight=10, key="1")
        queue.put("two", weight=10, key="2")
        self.assertEqual(queue.peek(), "one")
        with self.assertRaises(CapacityExceeded):
            queue.put("three", weight=10, key="3")
        self.assertEqual(queue.get(), "one")
        self.assertEqual(queue.get(), "two")
        self.assertEqual(queue.dequeued, 2)
        self.assertEqual(queue.peak_depth, 2)

    def test_remove_predicate(self) -> None:
        queue = BoundedQueue("remove", max_entries=4)
        queue.put({"id": 1}, key="1")
        queue.put({"id": 2}, key="2")
        removed = queue.remove_item(lambda item: item["id"] == 2)
        self.assertEqual(removed["id"], 2)
        self.assertEqual(len(queue), 1)


class UtilityTests(unittest.TestCase):
    def test_percentile(self) -> None:
        self.assertEqual(percentile([1, 2, 3, 4], 0.5), 2.5)
        self.assertEqual(percentile([], 0.99), 0.0)

    def test_trace_ring_is_capped(self) -> None:
        recorder = TraceRecorder(max_events=3)
        for index in range(5):
            recorder.record("EVENT", index, index=index)
        events = recorder.as_list()
        self.assertEqual([event["index"] for event in events], [2, 3, 4])
        self.assertEqual(recorder.recorded, 5)


if __name__ == "__main__":
    unittest.main()
