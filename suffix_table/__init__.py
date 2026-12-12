from __future__ import annotations

from .format import (
    CORRUPTION_KINDS,
    KIND_DUPLICATE,
    KIND_MISSING_TERMINATOR,
    KIND_OUT_OF_RANGE,
    Corruption,
    QueryResult,
    ValidationResult,
)
from .reference import (
    brute_suffix_array,
    inject_corruption,
    inject_duplicate_suffix,
    inject_missing_terminator,
    inject_out_of_range_rank,
    make_corpus,
    reference_interval,
)
from .sais import build_rank, build_sa
from .table import SuffixLookupTable, SuffixTableError

__all__ = [
    "CORRUPTION_KINDS",
    "KIND_DUPLICATE",
    "KIND_MISSING_TERMINATOR",
    "KIND_OUT_OF_RANGE",
    "Corruption",
    "QueryResult",
    "ValidationResult",
    "SuffixLookupTable",
    "SuffixTableError",
    "brute_suffix_array",
    "build_rank",
    "build_sa",
    "inject_corruption",
    "inject_duplicate_suffix",
    "inject_missing_terminator",
    "inject_out_of_range_rank",
    "make_corpus",
    "reference_interval",
]
