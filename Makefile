.PHONY: help compile test benchmark verify quick

PYTHON ?= python3

help:
	@echo "make compile   Byte-compile the package"
	@echo "make test      Run unittest suite"
	@echo "make benchmark Run the 100k-request SLO benchmark"
	@echo "make quick     Run a small smoke benchmark"
	@echo "make verify    Compile, test, and run full benchmark"

compile:
	$(PYTHON) -m compileall -q memory_negotiation benchmark_memory_negotiation.py

test:
	$(PYTHON) -m unittest discover -s tests -v

benchmark:
	$(PYTHON) benchmark_memory_negotiation.py --requests 100000 \
	  --output artifacts/memory-negotiation-benchmark.json

quick:
	$(PYTHON) benchmark_memory_negotiation.py --quick --output /tmp/memory-negotiation-quick.json

verify: compile test benchmark
