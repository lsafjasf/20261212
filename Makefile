PYTHON ?= python3

.PHONY: all compile test check bench verify clean

all: verify

compile:
	$(PYTHON) -m compileall -q tombstone_tier tests

test:
	$(PYTHON) -m unittest discover -s tests -v

check:
	$(PYTHON) -m tombstone_tier check --json-out artifacts/verification-report.json

bench:
	$(PYTHON) -m tombstone_tier bench

verify:
	bash scripts/verify.sh

clean:
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	rm -rf .pytest_cache
