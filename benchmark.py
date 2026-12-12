#!/usr/bin/env python3
"""Convenience entry point for the memory negotiation benchmark.

The full CLI lives in ``benchmark_memory_negotiation.py`` so the package module
``memory_negotiation.benchmark`` remains unambiguous.
"""

from benchmark_memory_negotiation import main


if __name__ == "__main__":
    raise SystemExit(main())
