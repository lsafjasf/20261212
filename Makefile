PYTHON ?= python3
SIZE ?= 1000000
QUERIES ?= 64
BENCH_QUERIES ?= 200

export PYTHONPATH := $(CURDIR)

.PHONY: help test acceptance bench compile clean

help:
	@printf 'targets:\n'
	@printf '  make test       run unittest suite\n'
	@printf '  make acceptance run reports/acceptance.json (SIZE=%s QUERIES=%s)\n' $(SIZE) $(QUERIES)
	@printf '  make bench      run million-scale benchmark (SIZE=%s QUERIES=%s)\n' $(SIZE) $(BENCH_QUERIES)
	@printf '  make compile    byte-compile Python sources\n'
	@printf '  make clean      remove caches and generated index files\n'

compile:
	$(PYTHON) -m compileall -q suffix_table benchmarks tests acceptance.py

test: compile
	$(PYTHON) -m unittest discover -s tests -v

acceptance: compile
	$(PYTHON) acceptance.py --size $(SIZE) --queries $(QUERIES)

bench: compile
	$(PYTHON) benchmarks/run_benchmark.py --size $(SIZE) --queries $(BENCH_QUERIES) \
		--table reports/suffix-table-$(SIZE).slt --json-out reports/benchmark-$(SIZE).json

clean:
	rm -rf __pycache__ suffix_table/__pycache__ benchmarks/__pycache__ tests/__pycache__ .pytest_cache
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	rm -f reports/*.slt reports/*.load.json reports/benchmark-*.json reports/acceptance.json
