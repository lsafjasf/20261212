.PHONY: help test bench verify quick clean

PYTHON ?= python3

help:
	@echo "make test   - run unittest suite"
	@echo "make bench  - run 6000-task SLO benchmark and write artifacts/benchmark.json"
	@echo "make verify - run tests plus benchmark and write verification reports"
	@echo "make quick  - run the small end-to-end smoke benchmark"
	@echo "make clean  - remove Python cache files"

test:
	$(PYTHON) -m unittest discover -s tests -v

bench:
	$(PYTHON) scripts/benchmark.py

verify:
	$(PYTHON) scripts/verify.py

quick:
	$(PYTHON) scripts/benchmark.py --quick --output /tmp/uid4-0018-quick.json

clean:
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	rm -rf .pytest_cache
