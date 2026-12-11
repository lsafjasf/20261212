import unittest

from leveled_pq import LeveledPriorityQueue


class QueueBehaviorTest(unittest.TestCase):
    def build(self) -> LeveledPriorityQueue:
        queue = LeveledPriorityQueue()
        queue.push_level(0, 5, b"p5")
        queue.push_level(0, 1, b"p1")
        queue.push_level(2, 3, b"p3")
        queue.push_level(2, 3, b"p3-tie")
        queue.push_level(1, 9, b"p9")
        return queue

    def test_global_priority_order_across_levels(self):
        queue = self.build()
        order = [(e.priority, e.sequence) for e in queue.drain()]
        self.assertEqual(
            order,
            [(1, 1), (3, 2), (3, 3), (5, 0), (9, 4)],
        )

    def test_ties_broken_by_sequence(self):
        queue = LeveledPriorityQueue()
        queue.push_level(0, 7, b"a")
        queue.push_level(0, 7, b"b")
        queue.push_level(0, 7, b"c")
        payloads = [e.payload for e in queue.drain()]
        self.assertEqual(payloads, [b"a", b"b", b"c"])

    def test_level_sizes_and_payloads(self):
        queue = self.build()
        self.assertEqual(queue.total_elements, 5)
        self.assertEqual(queue.level_ids(), [0, 1, 2])
        self.assertEqual(queue.level_size(0), 2)
        self.assertEqual(queue.level_size(1), 1)
        self.assertEqual(queue.level_size(2), 2)
        self.assertEqual(queue.level_size(99), 0)

    def test_peek_does_not_remove(self):
        queue = self.build()
        first = queue.peek()
        again = queue.peek()
        self.assertEqual((first.priority, first.payload), (1, b"p1"))
        self.assertEqual((again.priority, again.payload), (1, b"p1"))
        self.assertEqual(queue.total_elements, 5)

    def test_pop_empty_returns_none(self):
        self.assertIsNone(LeveledPriorityQueue().pop())


if __name__ == "__main__":
    unittest.main()
