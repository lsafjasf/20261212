.PHONY: test sim verify clean compile

PYTHON ?= python3

compile:
	$(PYTHON) -m compileall -q volume_migration sim tests

test: compile
	$(PYTHON) -m unittest discover -s tests -v

sim:
	$(PYTHON) -m sim.run_migration --skip-real-fs

verify:
	$(PYTHON) -m sim.run_migration

clean:
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	rm -rf .pytest_cache .ruff_cache .mypy_cache
