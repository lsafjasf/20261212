"""Minimal end-to-end usage example for the leveled priority queue."""

from leveled_pq import LeveledPriorityQueue, dumps, loads


def main() -> None:
    queue = LeveledPriorityQueue()
    queue.push_level(level_id=0, priority=5, payload=b"task-five")
    queue.push_level(level_id=0, priority=1, payload=b"task-one")
    queue.push_level(level_id=2, priority=3, payload=b"task-three")

    blob = dumps(queue)
    result = loads(blob)

    print(f"healthy={result.healthy} recovered={result.recovered_elements}")
    for entry in result.queue.drain():
        print(f"level={entry.level_id} priority={entry.priority} "
              f"payload={entry.payload!r}")


if __name__ == "__main__":
    main()
