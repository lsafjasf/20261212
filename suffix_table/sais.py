from __future__ import annotations

from array import array
from collections.abc import Sequence

from .format import array_width


def build_sa(data: bytes | bytearray | memoryview) -> array:
    """Build a compact suffix array with prefix doubling.

    The implementation is intentionally dependency-free and deterministic.
    It returns an ``array('I')`` for corpora up to 2**32-1 positions and
    ``array('Q')`` for larger inputs.
    """

    text = bytes(data)
    count = len(text)
    if count == 0:
        return array("I")

    suffix_order = list(range(count))
    equivalence = list(text)
    prefix_length = 1

    while prefix_length < count:
        def sort_key(position: int) -> tuple[int, int]:
            first_rank = equivalence[position]
            second_position = position + prefix_length
            second_rank = equivalence[second_position] if second_position < count else -1
            return first_rank, second_rank

        suffix_order.sort(key=sort_key)

        new_equivalence = [0] * count
        class_id = 0
        previous_position = suffix_order[0]
        previous_second = (
            equivalence[previous_position + prefix_length]
            if previous_position + prefix_length < count
            else -1
        )
        new_equivalence[previous_position] = 0

        for current_position in suffix_order[1:]:
            current_second = (
                equivalence[current_position + prefix_length]
                if current_position + prefix_length < count
                else -1
            )
            if (
                equivalence[current_position] != equivalence[previous_position]
                or current_second != previous_second
            ):
                class_id += 1
            new_equivalence[current_position] = class_id
            previous_position = current_position
            previous_second = current_second

        equivalence = new_equivalence
        if class_id == count - 1:
            break
        prefix_length *= 2

    width = array_width(count)
    return array("I" if width == 4 else "Q", suffix_order)


def build_rank(suffix_array: Sequence[int], count: int) -> array:
    width = array_width(count)
    inverse = array("I" if width == 4 else "Q", [0]) * count
    for rank, position in enumerate(suffix_array):
        inverse[position] = rank
    return inverse
