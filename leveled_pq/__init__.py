"""Leveled priority queue with corruption-tolerant serialization."""

from .queue import LeveledPriorityQueue, Entry
from .serializer import dump, dumps, load, loads, LoadResult, LoadOptions

__all__ = [
    "LeveledPriorityQueue",
    "Entry",
    "dump",
    "dumps",
    "load",
    "loads",
    "LoadResult",
    "LoadOptions",
]

__version__ = "1.0.0"
